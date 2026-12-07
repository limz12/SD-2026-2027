package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Mantém R cópias, verifica posse e publica o catálogo cifrado. */
final class Reconciler implements AutoCloseable {
    private record Desafio(String chunk, int inicio, int comprimento, String nonce, String esperado) { }
    private record Pendente(String replica, String chunk, String esperado) { }
    private final EscritaReplicada escrita;
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private final Path desafios, versaoFile, eventos;
    private final SecureRandom aleatorio = new SecureRandom();
    private final Map<String, Pendente> pendentes = new HashMap<>();
    private long versao, ultimoManifesto;
    private int hashCatalogo;

    Reconciler(EscritaReplicada escrita) {
        this.escrita = escrita;
        Path dados = escrita.pastaDados();
        desafios = dados.resolve("desafios.txt");
        versaoFile = dados.resolve("manifesto-versao.txt");
        eventos = dados.resolve("eventos-lider.txt");
        try { if (Files.exists(versaoFile)) versao = Long.parseLong(Files.readString(versaoFile).strip()); }
        catch (IOException | NumberFormatException e) { throw new IllegalStateException("Versão de manifesto inválida", e); }
        versao = Math.max(versao, escrita.versaoRecuperada());
    }
    void iniciar() {
        timer.scheduleWithFixedDelay(this::solicitarRonda, Wire.RECONCILIACAO_MS,
                Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }
    void solicitarRonda() { escrita.naFila(() -> {
        try { ronda(); }
        catch (Exception e) { evento("ERRO", "Reconciliação " + e.getMessage()); }
    }); }
    private void ronda() throws IOException {
        repararSubreplicados();
        removerExcesso();
        desafiarPosse();
        publicarManifesto();
    }
    private void repararSubreplicados() {
        List<EntradaCatalogo> fila = escrita.catalogo().snapshot().stream()
                .filter(e -> escrita.catalogo().copiasNaoMortas(e.chunk().id(), escrita.registry()).size() < escrita.r())
                .sorted(Comparator.comparingInt(e -> escrita.catalogo()
                        .copiasNaoMortas(e.chunk().id(), escrita.registry()).size())).toList();
        int limite = Math.min(fila.size(), Wire.REPARACOES_POR_RONDA);
        for (EntradaCatalogo entrada : fila.subList(0, limite)) {
            String id = entrada.chunk().id();
            evento("SUBREPLICADO", id + " " + entrada.replicas().size() + "/" + escrita.r());
            if (escrita.emCurso(id)) continue;
            Path bin = escrita.pastaDados().resolve("selados").resolve(id + ".bin");
            if (Files.isRegularFile(bin)) { escrita.reparar(entrada, "selados"); continue; }
            CompletableFuture.supplyAsync(() -> {
                try { return escrita.recovery().pedirChunkComOrigem(entrada); }
                catch (IOException e) { return null; }
            }).thenAccept(origem -> {
                if (origem == null) return;
                try {
                    Sealed sealed = origem.sealed();
                    Path pasta = Files.createDirectories(bin.getParent());
                    String hdr = sealed.keyVersion() + ";" + Base64.getEncoder().encodeToString(sealed.salt())
                            + ";" + Base64.getEncoder().encodeToString(sealed.nonce()) + "\n";
                    gravar(pasta.resolve(id + ".hdr"), hdr.getBytes(StandardCharsets.UTF_8));
                    gravar(bin, sealed.ciphertext());
                    escrita.naFila(() -> escrita.reparar(entrada, origem.replica()));
                } catch (IOException e) { evento("ERRO", "FETCH para reparação " + id); }
            });
        }
    }
    private void removerExcesso() throws IOException {
        for (EntradaCatalogo entrada : escrita.catalogo().snapshot()) {
            int excesso = escrita.catalogo().copiasNaoMortas(entrada.chunk().id(), escrita.registry()).size()
                    - escrita.r();
            if (excesso <= 0) continue;
            evento("EXCESSO", entrada.chunk().id() + " " + excesso);
            Map<String, Long> livres = new HashMap<>();
            for (var replica : escrita.registry().snapshot()) livres.put(replica.id(),
                    replica.quota() - replica.usados() - replica.reservados());
            for (String id : escrita.catalogo().copiasNaoMortas(entrada.chunk().id(), escrita.registry())
                    .stream().filter(livres::containsKey)
                    .sorted(Comparator.comparingLong(livres::get)).limit(excesso).toList()) {
                if (escrita.publicador().test(Wire.topicReplica(id),
                        new MensagemWire(MensagemWire.Tipo.DELETE, List.of(entrada.chunk().id())).encode())) {
                    escrita.catalogo().removerReplica(entrada.chunk().id(), id);
                    evento("REMOVIDO", entrada.chunk().id() + ";" + id);
                }
            }
        }
    }
    void onInventario(String replica, String lista) {
        Set<String> presentes = new HashSet<>();
        for (String id : lista.split(",")) if (!id.isEmpty()) presentes.add(id);
        for (EntradaCatalogo entrada : escrita.catalogo().snapshot()) {
            if (entrada.replicas().contains(replica) && !presentes.contains(entrada.chunk().id())) {
                try { escrita.catalogo().removerReplica(entrada.chunk().id(), replica); }
                catch (IOException e) { evento("ERRO", "INVENTARIO sem cópia " + replica + " " + entrada.chunk().id()); }
            }
        }
        Set<String> conhecidos = new HashSet<>();
        for (EntradaCatalogo e : escrita.catalogo().snapshot()) conhecidos.add(e.chunk().id());
        for (String id : presentes) {
            try {
                if (conhecidos.contains(id)) escrita.catalogo().adicionarReplica(id, replica);
                else escrita.publicador().test(Wire.topicReplica(replica),
                        new MensagemWire(MensagemWire.Tipo.DELETE, List.of(id)).encode());
            } catch (IOException e) { evento("ERRO", "INVENTARIO " + replica + " " + id); }
        }
    }
    void precalcular(ChunkSelado chunk) {
        if (Files.exists(desafios)) try {
            try (var linhas = Files.lines(desafios)) {
                if (linhas.anyMatch(l -> l.startsWith(chunk.id() + ";"))) return;
            }
        } catch (IOException e) { evento("ERRO", "desafios.txt " + e.getMessage()); }
        Path bin = escrita.pastaDados().resolve("selados").resolve(chunk.id() + ".bin");
        try {
            byte[] bytes = Files.readAllBytes(bin);
            int comprimento = Math.min(Wire.DESAFIO_BYTES, bytes.length);
            StringBuilder linhas = new StringBuilder();
            for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
                int inicio = aleatorio.nextInt(bytes.length - comprimento + 1);
                byte[] nonce = new byte[32]; aleatorio.nextBytes(nonce);
                byte[] prova = new byte[nonce.length + comprimento];
                System.arraycopy(nonce, 0, prova, 0, nonce.length);
                System.arraycopy(bytes, inicio, prova, nonce.length, comprimento);
                linhas.append(chunk.id()).append(';').append(inicio).append(';').append(comprimento)
                        .append(';').append(Base64.getEncoder().encodeToString(nonce)).append(';')
                        .append(ChunkCrypto.hash(prova)).append('\n');
            }
            Files.writeString(desafios, linhas, java.nio.file.StandardOpenOption.CREATE,
                    java.nio.file.StandardOpenOption.APPEND);
        } catch (IOException | GeneralSecurityException e) { evento("ERRO", "Desafios " + chunk.id()); }
    }
    private void desafiarPosse() throws IOException {
        if (!Files.exists(desafios)) return;
        List<String> linhas = Files.readAllLines(desafios);
        if (linhas.isEmpty()) return;
        int indice = aleatorio.nextInt(linhas.size());
        String[] p = linhas.get(indice).split(";", -1);
        if (p.length != 5) throw new IOException("desafios.txt inválido");
        Set<String> copias = escrita.catalogo().copiasNaoMortas(p[0], escrita.registry());
        if (copias.isEmpty()) return;
        String replica = copias.stream().sorted().toList().get(aleatorio.nextInt(copias.size()));
        String pedido = UUID.randomUUID().toString();
        String mensagem = new MensagemWire(MensagemWire.Tipo.POSSE_Q,
                List.of(pedido, p[0], p[1], p[2], p[3])).encode();
        if (!escrita.publicador().test(Wire.topicReplica(replica), mensagem)) return;
        pendentes.put(pedido, new Pendente(replica, p[0], p[4]));
        linhas.remove(indice);
        gravar(desafios, (String.join("\n", linhas) + (linhas.isEmpty() ? "" : "\n")).getBytes(StandardCharsets.UTF_8));
        timer.schedule(() -> escrita.naFila(() -> falhaPosse(pedido)), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }
    void onPosse(String autenticado, List<String> campos) {
        Pendente p = pendentes.get(campos.get(1));
        if (p == null || !p.replica().equals(autenticado) || !campos.get(0).equals(autenticado)) return;
        pendentes.remove(campos.get(1));
        if (!p.esperado().equals(campos.get(2))) falhaPosse(p, campos.get(1));
    }
    private void falhaPosse(String pedido) {
        Pendente p = pendentes.remove(pedido);
        if (p != null) falhaPosse(p, pedido);
    }
    private void falhaPosse(Pendente p, String pedido) {
        evento("POSSE_FALHOU", p.chunk() + ";" + p.replica() + ";" + pedido);
        try { escrita.catalogo().removerReplica(p.chunk(), p.replica()); }
        catch (IOException e) { evento("ERRO", "Remover cópia após POSSE " + e.getMessage()); }
    }
    private void publicarManifesto() throws IOException {
        byte[] conteudo = escrita.catalogo().paraManifesto();
        int hash = 31 * java.util.Arrays.hashCode(conteudo) + escrita.catalogo().r();
        long agora = System.currentTimeMillis();
        if (hash == hashCatalogo && agora - ultimoManifesto < Wire.MANIFESTO_MS) return;
        try {
            long seguinte = versao + 1;
            byte[] vinculado = (seguinte + ";" + escrita.catalogo().r() + "\n"
                    + new String(conteudo, StandardCharsets.UTF_8))
                    .getBytes(StandardCharsets.UTF_8);
            Sealed sealed = escrita.recovery().crypto().seal(vinculado);
            MensagemWire mensagem = new MensagemWire(MensagemWire.Tipo.MANIFESTO,
                    List.of(Long.toString(seguinte), sealed.id(), Integer.toString(sealed.keyVersion()),
                            Base64.getEncoder().encodeToString(sealed.salt()),
                            Base64.getEncoder().encodeToString(sealed.nonce()),
                            Base64.getEncoder().encodeToString(sealed.ciphertext())));
            gravar(versaoFile, Long.toString(seguinte).getBytes(StandardCharsets.UTF_8));
            versao = seguinte; ultimoManifesto = agora; hashCatalogo = hash;
            for (var replica : escrita.registry().snapshot()) if (replica.estado() != HeartbeatMonitor.Estado.MORTA)
                escrita.publicador().test(Wire.topicReplica(replica.id()), mensagem.encode());
            evento("MANIFESTO", Long.toString(versao));
        } catch (GeneralSecurityException e) { throw new IOException("Cifra do manifesto falhou", e); }
    }
    long versao() { return versao; }
    int reparacoesEmCurso() { return pendentes.size(); }
    private void evento(String tipo, String detalhe) {
        try { EventosLider.registar(eventos, tipo, detalhe); }
        catch (IOException e) { System.err.println("ERRO " + tipo + " " + e.getMessage()); }
    }
    private static void gravar(Path destino, byte[] bytes) throws IOException {
        Path tmp = Files.createTempFile(destino.getParent(), "atualizar-", ".tmp");
        try { Files.write(tmp, bytes); Files.move(tmp, destino,
                StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING); }
        finally { Files.deleteIfExists(tmp); }
    }
    @Override public void close() { timer.shutdownNow(); }
}

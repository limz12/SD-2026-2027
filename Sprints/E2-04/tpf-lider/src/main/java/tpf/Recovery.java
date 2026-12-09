package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.GeneralSecurityException;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;

/** Pede bytes às réplicas e verifica hash e GCM antes de expor registos. */
public final class Recovery {
    public record Resultado(List<Registo> registos, List<String> replicas, List<String> falhas) { }
    private record Dados(String replica, Sealed sealed) { }
    record FetchResult(String replica, Sealed sealed) { }
    private record Manifesto(long versao, Sealed sealed) { }
    private final Path dados;
    private final Catalog catalogo;
    private final ReplicaRegistry registry;
    private final ChunkCrypto crypto;
    private volatile BiPredicate<String, String> publicar;
    private final Map<String, CompletableFuture<Dados>> pedidos = new ConcurrentHashMap<>();
    private final Map<String, Manifesto> manifestos = new ConcurrentHashMap<>();
    private final java.util.concurrent.atomic.AtomicReference<Manifesto> primeiroManifesto =
            new java.util.concurrent.atomic.AtomicReference<>();
    private final Map<String, Set<String>> inventarios = new ConcurrentHashMap<>();
    private volatile boolean recuperacaoTotal;
    boolean emRecuperacaoTotal() { return recuperacaoTotal; }
    void onInventario(String autenticado, List<String> campos) {
        if (campos.size() != 4 || !autenticado.equals(campos.get(0))) return;
        Set<String> ids = campos.get(3).isEmpty() ? Set.of() : Set.of(campos.get(3).split(","));
        if (ids.size() == Integer.parseInt(campos.get(2))) inventarios.put(autenticado, ids);
    }

    Recovery(Path dados, Catalog catalogo, ReplicaRegistry registry, byte[] chave) {
        this.dados = dados; this.catalogo = catalogo; this.registry = registry;
        crypto = new ChunkCrypto(chave);
    }
    void iniciar(BiPredicate<String, String> publicar) { this.publicar = publicar; }
    ChunkCrypto crypto() { return crypto; }

    void onData(String autenticado, List<String> campos) {
        if (!autenticado.equals(campos.get(0))) return;
        CompletableFuture<Dados> futuro = pedidos.get(campos.get(1));
        if (futuro == null) return;
        try {
            Sealed sealed = new Sealed(campos.get(2), Integer.parseInt(campos.get(3)),
                    Base64.getDecoder().decode(campos.get(4)), Base64.getDecoder().decode(campos.get(5)),
                    Base64.getDecoder().decode(campos.get(6)));
            futuro.complete(new Dados(autenticado, sealed));
        } catch (IllegalArgumentException e) { futuro.completeExceptionally(e); }
    }
    void onManifesto(String autenticado, List<String> campos) {
        try {
            long versao = Long.parseLong(campos.get(0));
            Sealed sealed = new Sealed(campos.get(1), Integer.parseInt(campos.get(2)),
                    Base64.getDecoder().decode(campos.get(3)), Base64.getDecoder().decode(campos.get(4)),
                    Base64.getDecoder().decode(campos.get(5)));
            primeiroManifesto.compareAndSet(null, new Manifesto(versao, sealed));
            manifestos.merge(autenticado, new Manifesto(versao, sealed),
                    (antigo, novo) -> novo.versao() > antigo.versao() ? novo : antigo);
        } catch (IllegalArgumentException ignored) { }
    }

    /** A chamada corre fora da fila de ACK para que as respostas possam ser processadas. */
    public Resultado recuperar(long de, long ate) throws IOException {
        List<Registo> encontrados = new ArrayList<>();
        List<String> fontes = new ArrayList<>(), falhas = new ArrayList<>();
        for (EntradaCatalogo entrada : catalogo.chunksEntre(de, ate)) {
            Dados dadosChunk = pedirChunk(entrada, falhas);
            if (dadosChunk == null) throw new IOException("Faltam LSN " + entrada.chunk().lsnDe()
                    + ".." + entrada.chunk().lsnAte());
            fontes.add(dadosChunk.replica());
            try {
                for (Registo registo : Chunk.abrir(crypto.open(dadosChunk.sealed()))) {
                    if (registo.getLsn() >= de && registo.getLsn() <= ate) encontrados.add(registo);
                }
            } catch (GeneralSecurityException e) { throw new IOException("Autenticação do chunk falhou", e); }
        }
        encontrados.sort(Comparator.comparingLong(Registo::getLsn));
        long esperado = de;
        for (Registo registo : encontrados) {
            if (registo.getLsn() != esperado) throw new IOException("Falta o LSN " + esperado);
            esperado++;
        }
        if (esperado <= ate) throw new IOException("Faltam LSN " + esperado + ".." + ate);
        return new Resultado(List.copyOf(encontrados), List.copyOf(fontes), List.copyOf(falhas));
    }

    Sealed pedirChunk(EntradaCatalogo entrada) throws IOException {
        Dados resposta = pedirChunk(entrada, new ArrayList<>());
        return resposta == null ? null : resposta.sealed();
    }
    FetchResult pedirChunkComOrigem(EntradaCatalogo entrada) throws IOException {
        Dados resposta = pedirChunk(entrada, new ArrayList<>());
        return resposta == null ? null : new FetchResult(resposta.replica(), resposta.sealed());
    }

    private Dados pedirChunk(EntradaCatalogo entrada, List<String> falhas) throws IOException {
        Set<String> vivas = new java.util.HashSet<>(entrada.replicas());
        vivas.retainAll(registry.snapshot().stream()
                .filter(r -> r.estado() != HeartbeatMonitor.Estado.MORTA)
                .map(ReplicaRegistry.Replica::id).collect(java.util.stream.Collectors.toSet()));
        Map<String, Long> frescura = new java.util.HashMap<>();
        registry.snapshot().forEach(r -> frescura.put(r.id(), r.ultimoHeartbeatNanos()));
        for (String replica : vivas.stream().sorted(Comparator.comparingLong(
                (String id) -> frescura.getOrDefault(id, 0L)).reversed()).toList()) {
            String pedido = UUID.randomUUID().toString();
            CompletableFuture<Dados> resposta = new CompletableFuture<>();
            pedidos.put(pedido, resposta);
            try {
                String mensagem = new MensagemWire(MensagemWire.Tipo.FETCH,
                        List.of(pedido, entrada.chunk().id())).encode();
                if (!publicar.test(Wire.topicReplica(replica), mensagem)) continue;
                Dados dadosChunk = resposta.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                if (!dadosChunk.replica().equals(replica) || !dadosChunk.sealed().id().equals(entrada.chunk().id())) continue;
                try {
                    if (!ChunkCrypto.hash(dadosChunk.sealed().ciphertext()).equals(entrada.chunk().id()))
                        throw new GeneralSecurityException("SHA-256 inválido");
                    crypto.open(dadosChunk.sealed());
                    return dadosChunk;
                } catch (GeneralSecurityException e) {
                    falhas.add(entrada.chunk().id() + " " + replica);
                    EventosLider.registar(dados.resolve("eventos-lider.txt"), "INTEGRIDADE",
                            entrada.chunk().id() + ";" + replica);
                }
            } catch (java.util.concurrent.ExecutionException e) {
                falhas.add(entrada.chunk().id() + " " + replica);
                EventosLider.registar(dados.resolve("eventos-lider.txt"), "INTEGRIDADE",
                        entrada.chunk().id() + ";" + replica);
            } catch (Exception e) {
                if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            } finally { pedidos.remove(pedido); }
        }
        return null;
    }

    /** Reconstrói uma instalação sem catálogo a partir do manifesto válido mais recente. */
    public long recuperarTudo() throws IOException {
        recuperacaoTotal = true;
        manifestos.clear();
        inventarios.clear();
        primeiroManifesto.set(null);
        long prazo = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Wire.ESPERA_MANIFESTO_MS);
        while (System.nanoTime() < prazo) {
            publicar.test(Wire.TOPICO_CTL, new MensagemWire(MensagemWire.Tipo.MANIFESTO_Q,
                    List.of(UUID.randomUUID().toString())).encode());
            try { Thread.sleep(Math.min(500, Wire.ESPERA_MANIFESTO_MS)); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
        }
        Manifesto melhor = null;
        byte[] conteudo = null;
        int rManifesto = Wire.R;
        var candidatos = Wire.FALHA == 5 && primeiroManifesto.get() != null
                ? List.of(primeiroManifesto.get()) : manifestos.values();
        for (Manifesto candidato : candidatos) {
            if (melhor != null && candidato.versao() <= melhor.versao()) continue;
            try {
                String aberto = new String(crypto.open(candidato.sealed()), StandardCharsets.UTF_8);
                int fim = aberto.indexOf('\n');
                if (fim < 0) continue;
                String[] cabecalho = aberto.substring(0, fim).split(";", -1);
                if (cabecalho.length != 2 || Long.parseLong(cabecalho[0]) != candidato.versao()) continue;
                int novoR = Integer.parseInt(cabecalho[1]);
                if (novoR < Wire.W_MIN) continue;
                melhor = candidato; rManifesto = novoR;
                conteudo = aberto.substring(fim + 1).getBytes(StandardCharsets.UTF_8);
            } catch (GeneralSecurityException | NumberFormatException ignored) { }
        }
        if (melhor == null) throw new IOException("Nenhum manifesto válido recebido");
        Path temporaria = Files.createTempDirectory(dados, "recuperacao-");
        Catalog provisoria = new Catalog(temporaria);
        provisoria.deManifesto(conteudo);
        provisoria.configurarR(rManifesto);
        publicar.test(Wire.TOPICO_CTL, new MensagemWire(MensagemWire.Tipo.INVENTARIO_Q,
                List.of(UUID.randomUUID().toString())).encode());
        try { Thread.sleep(Math.min(Wire.ESPERA_MANIFESTO_MS, 2000)); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
        for (var inventario : inventarios.entrySet()) for (String id : inventario.getValue()) {
            if (!provisoria.copias(id).isEmpty()) provisoria.adicionarReplica(id, inventario.getKey());
        }
        descobrirChunksPosterioresAoManifesto(provisoria);
        StringBuilder duraveis = new StringBuilder();
        for (String linha : new String(provisoria.paraManifesto(), StandardCharsets.UTF_8).split("\n"))
            if (linha.endsWith(";DURAVEL")) duraveis.append(linha).append('\n');
        List<Registo> registos = new ArrayList<>();
        Path selados = Files.createDirectories(dados.resolve("selados"));
        for (EntradaCatalogo entrada : provisoria.snapshot().stream()
                .filter(e -> e.estado() == EntradaCatalogo.Estado.DURAVEL).toList()) {
            Dados resposta = pedirChunk(entrada, new ArrayList<>());
            if (resposta == null) throw new IOException("Chunk durável indisponível: " + entrada.chunk().id());
            Sealed sealed = resposta.sealed();
            try { registos.addAll(Chunk.abrir(crypto.open(sealed))); }
            catch (GeneralSecurityException e) { throw new IOException(e); }
            String hdr = sealed.keyVersion() + ";" + Base64.getEncoder().encodeToString(sealed.salt())
                    + ";" + Base64.getEncoder().encodeToString(sealed.nonce()) + "\n";
            gravar(selados.resolve(sealed.id() + ".hdr"), hdr.getBytes(StandardCharsets.UTF_8));
            gravar(selados.resolve(sealed.id() + ".bin"), sealed.ciphertext());
        }
        registos.sort(Comparator.comparingLong(Registo::getLsn));
        long esperado = 1;
        for (Registo registo : registos) {
            if (registo.getLsn() != esperado)
                throw new IOException("Sequência recuperada incompleta no LSN " + esperado);
            esperado++;
        }
        StringBuilder linhas = new StringBuilder();
        for (Registo r : registos) linhas.append(r.toLine()).append('\n');
        gravar(dados.resolve("registos.log"), linhas.toString().getBytes(StandardCharsets.UTF_8));
        catalogo.deManifesto(duraveis.toString().getBytes(StandardCharsets.UTF_8));
        catalogo.configurarR(rManifesto);
        recuperacaoTotal = false;
        for (var inventario : inventarios.entrySet()) for (String id : inventario.getValue()) {
            if (catalogo.copias(id).isEmpty()) publicar.test(Wire.topicReplica(inventario.getKey()),
                    new MensagemWire(MensagemWire.Tipo.DELETE, List.of(id)).encode());
        }
        EventosLider.registar(dados.resolve("eventos-lider.txt"), "RECUPERADO",
                (registos.isEmpty() ? 0 : registos.get(0).getLsn()) + ";"
                        + (registos.isEmpty() ? 0 : registos.get(registos.size() - 1).getLsn()) + ";" + registos.size());
        Files.deleteIfExists(temporaria.resolve("catalogo.txt"));
        Files.deleteIfExists(temporaria.resolve("r.txt"));
        Files.deleteIfExists(temporaria);
        return melhor.versao();
    }

    /** Um chunk com quorum pode ter sido confirmado depois do último manifesto publicado. */
    private void descobrirChunksPosterioresAoManifesto(Catalog provisoria) throws IOException {
        Set<String> conhecidos = new HashSet<>();
        for (EntradaCatalogo entrada : provisoria.snapshot()) conhecidos.add(entrada.chunk().id());
        Map<String, Set<String>> localizacoes = new HashMap<>();
        for (var inventario : inventarios.entrySet()) for (String id : inventario.getValue())
            if (!conhecidos.contains(id) && id.matches("[0-9a-f]{64}"))
                localizacoes.computeIfAbsent(id, ignorado -> new HashSet<>()).add(inventario.getKey());
        int quorum = Math.max(Wire.W_MIN, provisoria.r() / 2 + 1);
        for (var candidato : localizacoes.entrySet()) {
            if (candidato.getValue().size() < quorum) continue;
            String id = candidato.getKey();
            EntradaCatalogo localizacao = new EntradaCatalogo(new ChunkSelado(id, 1, 1, 1),
                    candidato.getValue(), EntradaCatalogo.Estado.DURAVEL);
            Dados dadosChunk = pedirChunk(localizacao, new ArrayList<>());
            if (dadosChunk == null) throw new IOException("Chunk confirmado no inventário mas indisponível: " + id);
            List<Registo> registos;
            try { registos = Chunk.abrir(crypto.open(dadosChunk.sealed())); }
            catch (GeneralSecurityException e) { throw new IOException("Chunk do inventário inválido: " + id, e); }
            if (registos.isEmpty()) throw new IOException("Chunk vazio no inventário: " + id);
            long primeiro = registos.get(0).getLsn();
            for (int i = 1; i < registos.size(); i++)
                if (registos.get(i).getLsn() != registos.get(i - 1).getLsn() + 1)
                    throw new IOException("LSN descontínuos no chunk " + id);
            long ultimo = registos.get(registos.size() - 1).getLsn();
            for (EntradaCatalogo existente : provisoria.snapshot())
                if (primeiro <= existente.chunk().lsnAte() && ultimo >= existente.chunk().lsnDe())
                    throw new IOException("LSN sobrepostos no inventário: " + id);
            provisoria.adicionar(new ChunkSelado(id, primeiro, ultimo, dadosChunk.sealed().ciphertext().length));
            for (String replica : candidato.getValue()) provisoria.confirmar(id, replica);
        }
    }

    private static void gravar(Path destino, byte[] bytes) throws IOException {
        Path temp = Files.createTempFile(destino.getParent(), "recuperar-", ".tmp");
        try {
            Files.write(temp, bytes);
            Files.move(temp, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(temp); }
    }
}

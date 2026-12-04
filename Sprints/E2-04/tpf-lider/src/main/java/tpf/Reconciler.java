package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Mantem o catalogo e as copias dos chunks em R replicas. */
public final class Reconciler implements AutoCloseable {
    private final Catalog catalogo;
    private final ReplicaRegistry replicas;
    private final PubSubHub hub;
    private final Path pastaDados;
    private final ChunkCrypto crypto;
    private final ScheduledExecutorService fila = Executors.newSingleThreadScheduledExecutor(
            r -> new Thread(r, "tpf-reconciler"));
    private final Random aleatorio = new Random();
    private volatile int r = Wire.R;
    private volatile int reparacoesEmCurso;
    private volatile int versaoManifesto;
    private boolean catalogoMudou;

    public Reconciler(Catalog catalogo, ReplicaRegistry replicas, PubSubHub hub, Path pastaDados,
                      ChunkCrypto crypto) {
        this.catalogo = catalogo;
        this.replicas = replicas;
        this.hub = hub;
        this.pastaDados = pastaDados.toAbsolutePath();
        this.crypto = crypto;
    }

    public Reconciler(Catalog catalogo, ReplicaRegistry replicas, PubSubHub hub, Path pastaDados,
                      byte[] masterKey) {
        this(catalogo, replicas, hub, pastaDados, new ChunkCrypto(masterKey));
    }

    public void iniciar() {
        fila.scheduleWithFixedDelay(this::ronda, Wire.RECONCILIACAO_MS,
                Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }

    public synchronized void ronda() {
        repararSubreplicados();
        removerExcesso();
        desafiarPosse();
        publicarManifesto();
    }

    public void repararSubreplicados() {
        List<EntradaCatalogo> sub = new ArrayList<>(catalogo.snapshot());
        sub.sort(Comparator.comparingInt(e -> catalogo.copiasNaoMortas(e.chunk().id(), replicas)));
        int reparados = 0;
        for (EntradaCatalogo entrada : sub) {
            if (reparados >= Wire.REPARACOES_POR_RONDA) break;
            int copias = catalogo.copiasNaoMortas(entrada.chunk().id(), replicas);
            if (copias >= r) continue;
            evento("SUBREPLICADO", entrada.chunk().id() + " " + copias + "/" + r);
            Set<String> excluidas = new HashSet<>(entrada.replicas());
            List<String> destino = replicas.reserveAndChoose(entrada.chunk().id(),
                    entrada.chunk().tamanho(), r - copias, excluidas);
            if (destino.isEmpty()) continue;
            byte[] bin = lerBytesLocais(entrada.chunk());
            if (bin == null) continue;
            byte[] hdr = lerHdrLocal(entrada.chunk().id());
            if (hdr == null) continue;
            for (String id : destino) {
                boolean enviado = hub.publish(Wire.topicReplica(id),
                        new MensagemWire(MensagemWire.Tipo.STORE,
                                List.of(entrada.chunk().id(), Base64.getEncoder().encodeToString(hdr),
                                        Base64.getEncoder().encodeToString(bin))).encode());
                if (enviado) {
                    reparacoesEmCurso++;
                    evento("REPARACAO", entrada.chunk().id() + ";;" + id);
                    reparados++;
                }
            }
        }
    }

    public void removerExcesso() {
        for (EntradaCatalogo entrada : catalogo.snapshot()) {
            Set<String> copias = entrada.replicas();
            if (copias.size() <= r) continue;
            evento("EXCESSO", entrada.chunk().id() + " " + copias.size() + "/" + r);
            List<ReplicaRegistry.Replica> ordenadas = replicas.snapshot().stream()
                    .filter(replica -> copias.contains(replica.id()))
                    .sorted(Comparator.comparingLong(replica ->
                            replica.quota() - replica.usados() - replica.reservados()))
                    .toList();
            int excessos = copias.size() - r;
            for (ReplicaRegistry.Replica replica : ordenadas) {
                if (excessos-- <= 0) break;
                hub.publish(Wire.topicReplica(replica.id()),
                        new MensagemWire(MensagemWire.Tipo.DELETE,
                                List.of(entrada.chunk().id())).encode());
                try { catalogo.removerReplica(entrada.chunk().id(), replica.id()); }
                catch (IOException e) { evento("ERRO", "Catalogo " + e.getMessage()); }
                evento("REMOVIDO", entrada.chunk().id() + " " + replica.id());
            }
        }
    }

    public void desafiarPosse() {
        List<EntradaCatalogo> chunks = catalogo.snapshot();
        if (chunks.isEmpty()) return;
        EntradaCatalogo entrada = chunks.get(aleatorio.nextInt(chunks.size()));
        List<String> replicasComChunk = entrada.replicas().stream()
                .filter(id -> replicas.snapshot().stream().anyMatch(rp -> rp.id().equals(id)
                        && rp.estado() != HeartbeatMonitor.Estado.MORTA)).toList();
        if (replicasComChunk.isEmpty()) return;
        String replica = replicasComChunk.get(aleatorio.nextInt(replicasComChunk.size()));
        byte[] nonce = new byte[16];
        aleatorio.nextBytes(nonce);
        byte[] bin = lerBytesLocais(entrada.chunk());
        if (bin == null) return;
        int inicio = aleatorio.nextInt(Math.max(1, bin.length - Math.min(Wire.DESAFIO_BYTES, bin.length) + 1));
        int comprimento = Math.min(Wire.DESAFIO_BYTES, bin.length - inicio);
        String pedido = java.util.UUID.randomUUID().toString();
        hub.publish(Wire.topicReplica(replica),
                new MensagemWire(MensagemWire.Tipo.POSSE_Q,
                        List.of(pedido, entrada.chunk().id(), Integer.toString(inicio),
                                Integer.toString(comprimento), Base64.getEncoder().encodeToString(nonce))).encode());
    }

    public void publicarManifesto() {
        try {
            byte[] plano = catalogo.paraManifesto();
            Sealed sealed = crypto.seal(plano);
            versaoManifesto++;
            String versao = Integer.toString(versaoManifesto);
            String hdrId = sealed.id();
            for (ReplicaRegistry.Replica replica : replicas.snapshot()) {
                if (replica.estado() == HeartbeatMonitor.Estado.MORTA) continue;
                hub.publish(Wire.topicReplica(replica.id()),
                        new MensagemWire(MensagemWire.Tipo.MANIFESTO,
                                List.of(versao, hdrId, Integer.toString(sealed.keyVersion()),
                                        Base64.getEncoder().encodeToString(sealed.salt()),
                                        Base64.getEncoder().encodeToString(sealed.nonce()),
                                        Base64.getEncoder().encodeToString(sealed.ciphertext()))).encode());
            }
            evento("MANIFESTO", versao);
            catalogoMudou = false;
        } catch (GeneralSecurityException | IOException e) {
            evento("ERRO", "Manifesto " + e.getMessage());
        }
    }

    public synchronized void onInventario(String replica, List<String> chunkIds) {
        Set<String> conhecidos = catalogo.snapshot().stream().map(e -> e.chunk().id()).collect(java.util.stream.Collectors.toSet());
        try {
            boolean eraMorta = replicas.snapshot().stream()
                    .anyMatch(rp -> rp.id().equals(replica) && rp.estado() == HeartbeatMonitor.Estado.MORTA);
            if (eraMorta) evento("REGRESSO", replica);
            for (String chunkId : chunkIds) {
                if (conhecidos.contains(chunkId)) {
                    catalogo.adicionarReplica(chunkId, replica);
                    catalogoMudou = true;
                } else {
                    hub.publish(Wire.topicReplica(replica),
                            new MensagemWire(MensagemWire.Tipo.DELETE, List.of(chunkId)).encode());
                }
            }
        } catch (IOException e) {
            evento("ERRO", "Inventario " + replica + " " + e.getMessage());
        }
    }

    public void definirR(int novoR) throws IOException {
        if (novoR <= 0) throw new IllegalArgumentException("R deve ser positivo");
        r = novoR;
        catalogo.definirR(novoR);
        catalogoMudou = true;
    }

    public int getR() { return r; }
    public int getVersaoManifesto() { return versaoManifesto; }
    public int getReparacoesEmCurso() { return reparacoesEmCurso; }

    private byte[] lerBytesLocais(ChunkSelado entrada) {
        try { return Files.readAllBytes(pastaDados.resolve("selados").resolve(entrada.id() + ".bin")); }
        catch (IOException e) { return null; }
    }

    private byte[] lerHdrLocal(String chunkId) {
        try { return Files.readAllBytes(pastaDados.resolve("selados").resolve(chunkId + ".hdr")); }
        catch (IOException e) { return null; }
    }

    private void evento(String tipo, String detalhe) {
        try { EventosLider.registar(pastaDados.resolve("eventos-lider.txt"), tipo, detalhe); }
        catch (IOException e) { System.err.println("ERRO " + tipo + ": " + e.getMessage()); }
    }

    @Override public void close() { fila.shutdownNow(); }
}

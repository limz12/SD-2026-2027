package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.*;
import java.util.Base64;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import tpf.EntradaCatalogo.Estado;

/**
 * Reconciliador periódico que mantém as R cópias de cada chunk ao longo do tempo.
 * Corre apenas no líder.
 */
public final class Reconciler {
    private final Catalog catalogo;
    private final ReplicaRegistry replicas;
    private final PubSubHub hub;
    private final Path selados;
    private final Path eventos;
    private final Path desafiosFicheiro;
    private final ChunkCrypto crypto;
    private final MasterKey masterKey;
    private final ScheduledExecutorService scheduler;
    private final AtomicBoolean executando = new AtomicBoolean(false);

    // Pedidos FETCH pendentes: pedidoId -> futuro que será completado quando chegar DATA
    private final Map<String, CompletableFuture<byte[]>> pedidosFetch = new ConcurrentHashMap<>();
    // Pedidos POSSE? pendentes: pedidoId -> futuro com o sha256 devolvido pela réplica
    private final Map<String, CompletableFuture<String>> pedidosPosse = new ConcurrentHashMap<>();
    // Desafios já utilizados (para não repetir)
    private final Set<String> desafiosUsados = ConcurrentHashMap.newKeySet();

    private final Random random = new Random();
    private long ultimoManifestoPublicado = 0;
    private boolean catalogoMudou = false;

    public Reconciler(Catalog catalogo, ReplicaRegistry replicas, PubSubHub hub,
                      Path pastaDados, ChunkCrypto crypto, MasterKey masterKey) {
        this.catalogo = catalogo;
        this.replicas = replicas;
        this.hub = hub;
        this.selados = pastaDados.resolve("selados");
        this.eventos = pastaDados.resolve("eventos-lider.txt");
        this.desafiosFicheiro = pastaDados.resolve("desafios.txt");
        this.crypto = crypto;
        this.masterKey = masterKey;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(
                r -> new Thread(r, "tpf-reconciler"));
    }

    public void arrancar() {
        if (executando.compareAndSet(false, true)) {
            scheduler.scheduleAtFixedRate(this::ronda, 0, Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
        }
    }

    public void parar() {
        executando.set(false);
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            scheduler.shutdownNow();
        }
    }

    /** Uma ronda de manutenção: reparar, remover excesso, desafiar posse, publicar manifesto. */
    private void ronda() {
        if (!executando.get()) return;
        try {
            repararSubreplicados();
            removerExcesso();
            desafiarPosse();
            publicarManifestoSeNecessario();
        } catch (Exception e) {
            System.err.println("ERRO na ronda do Reconciliador: " + e.getMessage());
        }
    }

    /**
     * 1. Repõe cópias perdidas para voltar a R.
     * Conta cópias em réplicas não MORTA (VIVA e SUSPEITA contam).
     * Repara no máximo REPARACOES_POR_RONDA chunks por ronda.
     */
    private void repararSubreplicados() throws IOException {
        List<ReplicaRegistry.Replica> snapReplicas = replicas.snapshot();
        Map<String, ReplicaRegistry.Replica> porId = snapReplicas.stream()
                .collect(Collectors.toMap(ReplicaRegistry.Replica::id, r -> r));

        List<Map.Entry<String, EntradaCatalogo>> subreplicados = new ArrayList<>();
        for (EntradaCatalogo entrada : catalogo.snapshot()) {
            String chunkId = entrada.chunk().id();
            long copiasVivas = entrada.replicas().stream()
                    .filter(id -> {
                        ReplicaRegistry.Replica r = porId.get(id);
                        return r != null && r.estado() != HeartbeatMonitor.Estado.MORTA;
                    })
                    .count();
            if (copiasVivas < Wire.R) {
                subreplicados.add(Map.entry(chunkId, entrada));
            }
        }

        // Ordenar por menos cópias primeiro
        subreplicados.sort(Comparator.comparingLong(e ->
                e.getValue().replicas().stream()
                        .filter(id -> {
                            ReplicaRegistry.Replica r = porId.get(id);
                            return r != null && r.estado() != HeartbeatMonitor.Estado.MORTA;
                        })
                        .count()));

        int reparados = 0;
        for (Map.Entry<String, EntradaCatalogo> entry : subreplicados) {
            if (reparados >= Wire.REPARACOES_POR_RONDA) break;

            String chunkId = entry.getKey();
            EntradaCatalogo entrada = entry.getValue();
            ChunkSelado chunk = entrada.chunk();

            Set<String> replicasComChunk = entrada.replicas().stream()
                    .filter(id -> {
                        ReplicaRegistry.Replica r = porId.get(id);
                        return r != null && r.estado() != HeartbeatMonitor.Estado.MORTA;
                    })
                    .collect(Collectors.toSet());

            int faltam = Wire.R - replicasComChunk.size();
            if (faltam <= 0) continue;

            // Escolher destino com reserveAndChoose, excluindo replicas que já têm o chunk
            List<String> destinos = replicas.reserveAndChoose(chunkId, chunk.tamanho(), faltam, replicasComChunk);
            if (destinos.isEmpty()) continue;

            // Obter bytes cifrados do chunk
            byte[] dadosBin = lerBytesSelados(chunkId);
            String origem = "selados";

            if (dadosBin == null) {
                // Pedir FETCH a uma réplica viva que tenha o chunk
                Optional<String> replicaFonte = replicasComChunk.stream()
                        .filter(id -> {
                            ReplicaRegistry.Replica r = porId.get(id);
                            return r != null && r.estado() != HeartbeatMonitor.Estado.MORTA;
                        })
                        .findFirst();
                if (replicaFonte.isEmpty()) continue;

                try {
                    dadosBin = fetchChunk(replicaFonte.get(), chunkId);
                } catch (Exception e) {
                    System.err.println("Falha ao fazer FETCH de " + chunkId + " de " + replicaFonte.get());
                    continue;
                }
                if (dadosBin == null) continue;
                origem = replicaFonte.get();
            }

            // Verificar hash antes de reenviar
            try {
                if (!ChunkCrypto.hash(dadosBin).equals(chunkId)) {
                    System.err.println("Hash inválido para " + chunkId + " obtido de " + origem);
                    continue;
                }
            } catch (GeneralSecurityException e) {
                System.err.println("Falha ao verificar hash de " + chunkId + ": " + e.getMessage());
                continue;
            }

            // Ler header do .hdr para enviar no STORE
            byte[] dadosHdr = lerBytesHeader(chunkId);
            if (dadosHdr == null) {
                dadosHdr = new byte[0];
            }

            // Enviar STORE para cada destino
            for (String destino : destinos) {
                boolean enviado = enviarStore(destino, chunkId, dadosHdr, dadosBin);
                if (enviado) {
                    try {
                        catalogo.adicionarReplica(chunkId, destino);
                        notificarMudancaCatalogo();
                    } catch (IOException e) {
                        System.err.println("Falha ao adicionar réplica " + destino + " ao catálogo: " + e.getMessage());
                    }
                    registar("REPARACAO", chunkId + " " + origem + " " + destino);
                    reparados++;
                }
            }
        }
    }

    /**
     * 2. Remove cópias em excesso acima de R.
     * Envia DELETE às réplicas com menos espaço livre até restarem R.
     */
    private void removerExcesso() throws IOException {
        List<ReplicaRegistry.Replica> snapReplicas = replicas.snapshot();
        Map<String, Long> livrePorReplica = new HashMap<>();
        for (ReplicaRegistry.Replica r : snapReplicas) {
            livrePorReplica.put(r.id(), r.quota() - r.usados());
        }

        for (EntradaCatalogo entrada : catalogo.snapshot()) {
            String chunkId = entrada.chunk().id();
            Set<String> copias = entrada.replicas();
            if (copias.size() <= Wire.R) continue;

            // Ordenar réplicas com o chunk por espaço livre crescente (menos livre primeiro)
            List<String> ordenadas = copias.stream()
                    .sorted(Comparator.comparingLong(livrePorReplica::get))
                    .collect(Collectors.toList());

            int aRemover = copias.size() - Wire.R;
            for (int i = 0; i < aRemover && i < ordenadas.size(); i++) {
                String replica = ordenadas.get(i);
                enviarDelete(replica, chunkId);
                catalogo.removerReplica(chunkId, replica);
                registar("REMOVIDO", chunkId + " " + replica);
            }
        }
    }

    /**
     * 3. Envia um POSSE? por ronda, a uma réplica e chunk aleatórios.
     * Usa desafio pré-calculado em desafios.txt.
     */
    private void desafiarPosse() throws IOException {
        if (!Files.isRegularFile(desafiosFicheiro)) return;

        List<String> linhas = Files.readAllLines(desafiosFicheiro);
        List<ReplicaRegistry.Replica> snapReplicas = replicas.snapshot();
        Map<String, ReplicaRegistry.Replica> porId = snapReplicas.stream()
                .collect(Collectors.toMap(ReplicaRegistry.Replica::id, r -> r));

        // Filtrar desafios ainda não usados e com réplica viva disponível
        List<String[]> candidatos = new ArrayList<>();
        for (String linha : linhas) {
            if (linha.isBlank() || desafiosUsados.contains(linha)) continue;
            String[] partes = linha.split(";", -1);
            if (partes.length < 5) continue;

            String chunkId = partes[0];
            Set<String> replicasComChunk = catalogo.copias(chunkId);
            if (replicasComChunk.isEmpty()) continue;

            Optional<String> replicaViva = replicasComChunk.stream()
                    .filter(id -> {
                        ReplicaRegistry.Replica r = porId.get(id);
                        return r != null && r.estado() != HeartbeatMonitor.Estado.MORTA;
                    })
                    .findAny();

            if (replicaViva.isPresent()) {
                candidatos.add(partes);
            }
        }

        if (candidatos.isEmpty()) return;

        Collections.shuffle(candidatos, random);
        String[] escolhido = candidatos.get(0);
        desafiosUsados.add(String.join(";", escolhido));

        String chunkId = escolhido[0];
        String inicio = escolhido[1];
        String comprimento = escolhido[2];
        String nonce = escolhido[3];
        String esperado = escolhido[4];

        // Encontrar réplica alvo viva que tem o chunk
        Set<String> replicasComChunk = catalogo.copias(chunkId);
        Optional<String> replicaAlvo = replicasComChunk.stream()
                .filter(id -> {
                    ReplicaRegistry.Replica r = porId.get(id);
                    return r != null && r.estado() != HeartbeatMonitor.Estado.MORTA;
                })
                .findAny();

        if (replicaAlvo.isEmpty()) return;

        String pedido = UUID.randomUUID().toString();
        CompletableFuture<String> futuro = new CompletableFuture<>();
        pedidosPosse.put(pedido, futuro);

        String msg = new MensagemWire(MensagemWire.Tipo.POSSE_QUERY,
                List.of(pedido, chunkId, inicio, comprimento, nonce)).encode();
        hub.publish(Wire.topicReplica(replicaAlvo.get()), msg);

        try {
            String respostaSha = futuro.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            if (!esperado.equalsIgnoreCase(respostaSha)) {
                registar("POSSE_FALHOU", chunkId + " " + replicaAlvo.get());
                catalogo.removerReplica(chunkId, replicaAlvo.get());
            }
        } catch (TimeoutException | InterruptedException | ExecutionException e) {
            registar("POSSE_FALHOU", chunkId + " " + replicaAlvo.get() + " timeout");
            catalogo.removerReplica(chunkId, replicaAlvo.get());
        } finally {
            pedidosPosse.remove(pedido);
        }
    }

    /**
     * 4. Publica manifesto se passou MANIFESTO_MS ou o catálogo mudou.
     */
    private void publicarManifestoSeNecessario() throws IOException {
        long agora = System.currentTimeMillis();
        if (!catalogoMudou && agora - ultimoManifestoPublicado < Wire.MANIFESTO_MS) {
            return;
        }

        byte[] manifestoBytes = catalogo.paraManifesto();
        Sealed sealed;
        try {
            sealed = crypto.seal(manifestoBytes);
        } catch (GeneralSecurityException e) {
            throw new IOException("Falha ao cifrar manifesto", e);
        }

        int versao = catalogo.proximaVersaoManifesto();
        String chunkId = sealed.id();
        String versaoChave = Integer.toString(sealed.keyVersion());
        String salt = Base64.getEncoder().encodeToString(sealed.salt());
        String nonce = Base64.getEncoder().encodeToString(sealed.nonce());
        String dados = Base64.getEncoder().encodeToString(sealed.ciphertext());

        List<ReplicaRegistry.Replica> snap = replicas.snapshot();
        for (ReplicaRegistry.Replica r : snap) {
            if (r.estado() != HeartbeatMonitor.Estado.MORTA) {
                hub.publish(Wire.topicReplica(r.id()),
                        new MensagemWire(MensagemWire.Tipo.MANIFESTO,
                                List.of(Integer.toString(versao), chunkId, versaoChave, salt, nonce, dados)).encode());
            }
        }

        registar("MANIFESTO", Integer.toString(versao));
        ultimoManifestoPublicado = agora;
        catalogoMudou = false;
    }

    /**
     * Chamado pelo líder quando chega uma mensagem DATA de uma réplica.
     * Completa o pedido FETCH pendente correspondente.
     */
    public void onData(String replica, String pedido, String chunkId,
                       String versaoChave, String salt, String nonce, String dadosB64) {
        CompletableFuture<byte[]> futuro = pedidosFetch.remove(pedido);
        if (futuro == null) return;
        try {
            byte[] dados = Base64.getDecoder().decode(dadosB64);
            futuro.complete(dados);
        } catch (Exception e) {
            futuro.completeExceptionally(e);
        }
    }

    /**
     * Chamado pelo líder quando chega uma mensagem POSSE de uma réplica.
     * Completa o pedido POSSE pendente correspondente.
     */
    public void onPosse(String replica, String pedido, String sha256) {
        CompletableFuture<String> futuro = pedidosPosse.remove(pedido);
        if (futuro == null) return;
        futuro.complete(sha256);
    }

    /**
     * Chamado quando o catálogo é alterado (ACK, adicionarReplica, removerReplica, etc.).
     * Indica que o manifesto deve ser republicado na próxima ronda.
     */
    public void notificarMudancaCatalogo() {
        this.catalogoMudou = true;
    }

    /**
     * Chamado quando uma réplica envia INVENTARIO.
     * Acrescenta cópias desconhecidas ao catálogo e envia DELETE de chunks desconhecidos.
     */
    public void onInventario(String replica, List<String> chunkIds) {
        List<ReplicaRegistry.Replica> snapReplicas = replicas.snapshot();
        Map<String, ReplicaRegistry.Replica> porId = snapReplicas.stream()
                .collect(Collectors.toMap(ReplicaRegistry.Replica::id, r -> r));
        ReplicaRegistry.Replica repInfo = porId.get(replica);

        if (repInfo != null && repInfo.estado() == HeartbeatMonitor.Estado.MORTA) {
            registar("REGRESSO", replica);
        }

        Map<String, EntradaCatalogo> estadoCatalogo = new HashMap<>();
        for (EntradaCatalogo e : catalogo.snapshot()) {
            estadoCatalogo.put(e.chunk().id(), e);
        }
        Set<String> reportados = new HashSet<>(chunkIds);

        // 1. Verificar chunks reportados pela réplica
        for (String chunkId : reportados) {
            EntradaCatalogo info = estadoCatalogo.get(chunkId);
            if (info == null) {
                // O catálogo não conhece este chunk -> mandar apagar
                enviarDelete(replica, chunkId);
            } else if (!info.replicas().contains(replica)) {
                // O catálogo conhece, mas ainda não tinha esta réplica registada
                try {
                    catalogo.adicionarReplica(chunkId, replica);
                    notificarMudancaCatalogo();
                } catch (IOException e) {
                    System.err.println("Falha ao adicionar réplica " + replica + " ao chunk " + chunkId + ": " + e.getMessage());
                }
            }
        }

        // 2. Verificar chunks que o catálogo diz que a réplica deveria ter mas não reportou
        for (Map.Entry<String, EntradaCatalogo> entry : estadoCatalogo.entrySet()) {
            String chunkId = entry.getKey();
            EntradaCatalogo info = entry.getValue();
            if (info.replicas().contains(replica) && !reportados.contains(chunkId)) {
                try {
                    catalogo.removerReplica(chunkId, replica);
                    enviarDelete(replica, chunkId);
                    notificarMudancaCatalogo();
                } catch (IOException e) {
                    System.err.println("Falha ao remover réplica " + replica + " do chunk " + chunkId + ": " + e.getMessage());
                }
            }
        }
    }

    /* ------------------------------------------------------------------ */
    /* Helpers privados                                                   */
    /* ------------------------------------------------------------------ */

    private byte[] lerBytesSelados(String chunkId) throws IOException {
        Path bin = selados.resolve(chunkId + ".bin");
        if (!Files.isRegularFile(bin)) {
            return null;
        }
        return Files.readAllBytes(bin);
    }

    private byte[] lerBytesHeader(String chunkId) throws IOException {
        Path hdr = selados.resolve(chunkId + ".hdr");
        if (!Files.isRegularFile(hdr)) {
            return null;
        }
        return Files.readAllBytes(hdr);
    }

    /**
     * Envia um FETCH a uma réplica e espera pela resposta DATA.
     * Devolve os bytes cifrados ou null se não houver resposta no timeout.
     */
    private byte[] fetchChunk(String replica, String chunkId) throws Exception {
        String pedido = UUID.randomUUID().toString();
        CompletableFuture<byte[]> futuro = new CompletableFuture<>();
        pedidosFetch.put(pedido, futuro);

        String msg = new MensagemWire(MensagemWire.Tipo.FETCH,
                List.of(pedido, chunkId)).encode();
        hub.publish(Wire.topicReplica(replica), msg);

        try {
            return futuro.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return null;
        } finally {
            pedidosFetch.remove(pedido);
        }
    }

    private void enviarDelete(String replica, String chunkId) {
        hub.publish(Wire.topicReplica(replica),
                new MensagemWire(MensagemWire.Tipo.DELETE, List.of(chunkId)).encode());
    }

    private boolean enviarStore(String replica, String chunkId, byte[] dadosHdr, byte[] dadosBin) {
        Base64.Encoder base64 = Base64.getEncoder();
        return hub.publish(Wire.topicReplica(replica),
                new MensagemWire(MensagemWire.Tipo.STORE,
                        List.of(chunkId,
                                base64.encodeToString(dadosHdr),
                                base64.encodeToString(dadosBin))).encode());
    }

    private void registar(String tipo, String detalhe) {
        try {
            EventosLider.registar(eventos, tipo, detalhe);
        } catch (IOException e) {
            System.err.println("ERRO ao registar evento " + tipo + ": " + e.getMessage());
        }
    }
}

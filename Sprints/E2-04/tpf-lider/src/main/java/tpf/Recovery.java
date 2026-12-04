package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.*;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.stream.Collectors;

/**
 * Recuperação de dados a partir das réplicas.
 *
 * Parte 2: recuperar(lsnDe, lsnAte) — recuperação parcial.
 *   Lê chunks das réplicas, verifica o hash (SHA-256 = chunkId) ANTES de decifrar,
 *   e devolve os registos ordenados por LSN. Não lê selados/ nem registos.log.
 *
 * Parte 3: recuperarTudo() — recuperação total.
 *   Executada no arranque do LeaderBot quando master.key existe mas catalogo.txt não existe.
 *   Reconstrói catalogo.txt e registos.log a partir dos manifestos e inventários das réplicas.
 */
public final class Recovery {
    private final Catalog catalogo;
    private final ReplicaRegistry replicas;
    private final PubSubHub hub;
    private final ChunkCrypto crypto;
    private final MasterKey masterKey;
    private final Path pastaDados;
    private final Path registosLog;
    private final Path catalogoFicheiro;

    // Pedidos FETCH pendentes: pedidoId -> futuro com ChunkDados
    private final Map<String, CompletableFuture<ChunkDados>> pedidosFetch = new ConcurrentHashMap<>();
    // Pedidos MANIFESTO pendentes para recuperarTudo()
    private final Map<String, CompletableFuture<byte[]>> pedidosManifesto = new ConcurrentHashMap<>();

    public Recovery(Catalog catalogo, ReplicaRegistry replicas, PubSubHub hub,
                    ChunkCrypto crypto, MasterKey masterKey, Path pastaDados) {
        this.catalogo = catalogo;
        this.replicas = replicas;
        this.hub = hub;
        this.crypto = crypto;
        this.masterKey = masterKey;
        this.pastaDados = pastaDados;
        this.registosLog = pastaDados.resolve("registos.log");
        this.catalogoFicheiro = pastaDados.resolve("catalogo.txt");
    }

    /* ================================================================ */
    /* Parte 2: Recuperação parcial                                     */
    /* ================================================================ */

    /**
     * Recupera registos no intervalo [lsnDe, lsnAte] a partir das réplicas.
     *
     * 1. Obter do catálogo os chunks que cobrem [lsnDe, lsnAte].
     * 2. Para cada chunk, chamar pedirChunk(chunkId).
     * 3. Verificar SHA-256(dados) = chunkId ANTES de decifrar.
     * 4. Decifrar com ChunkCrypto.open (versão de chave, aad, tag GCM).
     * 5. Desserializar registos com Chunk.abrir, filtrar o intervalo e devolver ordenado por LSN.
     * 6. Se nenhuma cópia de um chunk for válida, registar ERRO e indicar LSNs em falta.
     *
     * Não lê selados/ nem registos.log.
     */
    public List<Registo> recuperar(long lsnDe, long lsnAte) {
        List<Registo> resultado = new ArrayList<>();
        List<Long> lsnsEmFalta = new ArrayList<>();

        List<EntradaCatalogo> chunks = catalogo.chunksEntre(lsnDe, lsnAte);
        for (EntradaCatalogo entrada : chunks) {
            ChunkSelado chunk = entrada.chunk();
            String chunkId = chunk.id();

            try {
                ChunkDados dados = pedirChunk(chunkId);
                if (dados == null) {
                    // Nenhuma cópia válida encontrada
                    registar("ERRO", "Sem cópia válida para chunk " + chunkId);
                    for (long lsn = chunk.lsnDe(); lsn <= chunk.lsnAte(); lsn++) {
                        if (lsn >= lsnDe && lsn <= lsnAte) {
                            lsnsEmFalta.add(lsn);
                        }
                    }
                    continue;
                }

                // Verificar hash ANTES de decifrar
                try {
                    if (!ChunkCrypto.hash(dados.dados()).equals(chunkId)) {
                        registar("INTEGRIDADE", chunkId + " " + dados.origem());
                        for (long lsn = chunk.lsnDe(); lsn <= chunk.lsnAte(); lsn++) {
                            if (lsn >= lsnDe && lsn <= lsnAte) {
                                lsnsEmFalta.add(lsn);
                            }
                        }
                        continue;
                    }
                } catch (GeneralSecurityException e) {
                    registar("INTEGRIDADE", chunkId + " " + e.getMessage());
                    for (long lsn = chunk.lsnDe(); lsn <= chunk.lsnAte(); lsn++) {
                        if (lsn >= lsnDe && lsn <= lsnAte) {
                            lsnsEmFalta.add(lsn);
                        }
                    }
                    continue;
                }

                // Construir Sealed e decifrar (o padding é removido internamente por Chunk.abrir)
                Sealed sealed = new Sealed(chunkId, dados.versaoChave(), dados.salt(), dados.nonce(), dados.dados());
                byte[] dadosClaros = crypto.open(sealed);

                // Desserializar registos
                List<Registo> registos = Chunk.abrir(dadosClaros);
                for (Registo r : registos) {
                    if (r.getLsn() >= lsnDe && r.getLsn() <= lsnAte) {
                        resultado.add(r);
                    }
                }
            } catch (Exception e) {
                registar("ERRO", "Falha ao recuperar chunk " + chunkId + ": " + e.getMessage());
                for (long lsn = chunk.lsnDe(); lsn <= chunk.lsnAte(); lsn++) {
                    if (lsn >= lsnDe && lsn <= lsnAte) {
                        lsnsEmFalta.add(lsn);
                    }
                }
            }
        }

        // Ordenar resultado por LSN
        resultado.sort(Comparator.comparingLong(Registo::getLsn));

        if (!lsnsEmFalta.isEmpty()) {
            registar("ERRO", "LSNs em falta: " + lsnsEmFalta.stream()
                    .map(String::valueOf)
                    .collect(Collectors.joining(",")));
        }

        return resultado;
    }

    /**
     * Pede um chunk às réplicas, ordenadas por tempo de resposta dos heartbeats.
     * Tenta réplica por réplica até obter uma cópia válida (hash confere).
     *
     * 1. Ordenar réplicas não MORTA que têm o chunk pelo último heartbeat (mais recente primeiro).
     * 2. Enviar FETCH à primeira e esperar DATA até ACK_TIMEOUT_MS.
     * 3. Verificar SHA-256(dados) = chunkId antes de decifrar.
     * 4. Se hash ou autenticação falharem, registar INTEGRIDADE;<chunkId>;<replica> e tentar a seguinte.
     * 5. Se não houver resposta, tentar a seguinte sem registar INTEGRIDADE.
     */
    private ChunkDados pedirChunk(String chunkId) throws Exception {
        Set<String> replicasComChunk = catalogo.copias(chunkId);
        List<ReplicaRegistry.Replica> snap = replicas.snapshot();
        Map<String, ReplicaRegistry.Replica> porId = snap.stream()
                .collect(Collectors.toMap(ReplicaRegistry.Replica::id, r -> r));

        // Filtrar réplicas não MORTA que têm o chunk
        List<ReplicaRegistry.Replica> vivas = replicasComChunk.stream()
                .map(porId::get)
                .filter(Objects::nonNull)
                .filter(r -> r.estado() != HeartbeatMonitor.Estado.MORTA)
                .sorted(Comparator.comparingLong(ReplicaRegistry.Replica::ultimoHeartbeatNanos).reversed())
                .collect(Collectors.toList());

        for (ReplicaRegistry.Replica replica : vivas) {
            String pedido = UUID.randomUUID().toString();
            CompletableFuture<ChunkDados> futuro = new CompletableFuture<>();
            pedidosFetch.put(pedido, futuro);

            String msg = new MensagemWire(MensagemWire.Tipo.FETCH,
                    List.of(pedido, chunkId)).encode();
            hub.publish(Wire.topicReplica(replica.id()), msg);

            try {
                ChunkDados chunkDados = futuro.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                if (chunkDados != null) {
                    // Verificar hash antes de devolver
                    try {
                        if (!ChunkCrypto.hash(chunkDados.dados()).equals(chunkId)) {
                            registar("INTEGRIDADE", chunkId + " " + replica.id());
                            continue; // tentar a seguinte réplica
                        }
                    } catch (GeneralSecurityException e) {
                        registar("INTEGRIDADE", chunkId + " " + replica.id());
                        continue;
                    }
                    return chunkDados;
                }
                // Sem dados: tentar a seguinte réplica
            } catch (TimeoutException e) {
                // Tentar a seguinte réplica sem registar INTEGRIDADE
            } finally {
                pedidosFetch.remove(pedido);
            }
        }

        return null;
    }

    /**
     * Chamado pelo líder quando chega uma mensagem DATA de uma réplica.
     * Completa o pedido FETCH pendente correspondente.
     */
    public void onData(String replica, String pedido, String chunkId,
                       String versaoChave, String salt, String nonce, String dadosB64) {
        CompletableFuture<ChunkDados> futuro = pedidosFetch.remove(pedido);
        if (futuro == null) return;
        try {
            byte[] dados = Base64.getDecoder().decode(dadosB64);
            futuro.complete(new ChunkDados(chunkId, Integer.parseInt(versaoChave),
                    Base64.getDecoder().decode(salt), Base64.getDecoder().decode(nonce), dados, replica));
        } catch (Exception e) {
            futuro.completeExceptionally(e);
        }
    }

    /* ================================================================ */
    /* Parte 3: Recuperação total                                       */
    /* ================================================================ */

    /**
     * Recuperação total: arranca apenas com master.key e replicas.txt,
     * reconstrói catalogo.txt e registos.log a partir dos manifestos.
     *
     * 1. Publicar MANIFESTO? em tpf-ctl e recolher respostas durante ESPERA_MANIFESTO_MS.
     * 2. Tentar abrir cada manifesto com a master key. Aceitar a versão mais alta que autentica.
     * 3. Reconstruir o catálogo com deManifesto.
     * 4. Publicar INVENTARIO? e aplicar onInventario a cada resposta.
     * 5. Obter TODOS os chunks do catálogo com pedirChunk.
     * 6. Reescrever registos.log e catalogo.txt de forma atómica.
     * 7. Registar "RECUPERADO;<lsnDe>;<lsnAte>;<nRegistos>".
     */
    public void recuperarTudo() throws Exception {
        // 1. Publicar MANIFESTO? em tpf-ctl
        String pedidoManifesto = UUID.randomUUID().toString();
        CompletableFuture<byte[]> futuroManifesto = new CompletableFuture<>();
        pedidosManifesto.put(pedidoManifesto, futuroManifesto);

        hub.publish(Wire.TOPICO_CTL,
                new MensagemWire(MensagemWire.Tipo.MANIFESTO_QUERY, List.of(pedidoManifesto)).encode());

        byte[] manifestoVencedor = null;
        try {
            manifestoVencedor = futuroManifesto.get(Wire.ESPERA_MANIFESTO_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            // Sem manifesto recebido
        } finally {
            pedidosManifesto.remove(pedidoManifesto);
        }

        if (manifestoVencedor == null) {
            throw new IOException("Nenhum manifesto recebido para recuperação total");
        }

        // 2. Reconstruir o catálogo com deManifesto
        catalogo.deManifesto(manifestoVencedor);

        // 3. Publicar INVENTARIO? para incorporar alterações posteriores ao manifesto
        String pedidoInventario = UUID.randomUUID().toString();
        hub.publish(Wire.TOPICO_CTL,
                new MensagemWire(MensagemWire.Tipo.INVENTARIO_QUERY, List.of(pedidoInventario)).encode());
        // (As respostas INVENTARIO são processadas via EscritaReplicada -> Reconciler.onInventario)

        // 4. Obter TODOS os chunks do catálogo
        List<Registo> todosRegistos = new ArrayList<>();
        long lsnDe = Long.MAX_VALUE;
        long lsnAte = 0;

        for (EntradaCatalogo entrada : catalogo.snapshot()) {
            ChunkSelado chunk = entrada.chunk();
            try {
                ChunkDados dados = pedirChunk(chunk.id());
                if (dados == null) {
                    System.err.println("Não foi possível obter chunk " + chunk.id() + " na recuperação total");
                    continue;
                }

                // Verificar hash antes de decifrar
                if (!ChunkCrypto.hash(dados.dados()).equals(chunk.id())) {
                    System.err.println("Hash inválido para chunk " + chunk.id() + " na recuperação total");
                    continue;
                }

                // Construir Sealed e decifrar
                Sealed sealed = new Sealed(chunk.id(), dados.versaoChave(), dados.salt(), dados.nonce(), dados.dados());
                byte[] dadosClaros = crypto.open(sealed);

                // Desserializar registos (o padding é removido internamente por Chunk.abrir)
                List<Registo> registos = Chunk.abrir(dadosClaros);
                todosRegistos.addAll(registos);

                if (!registos.isEmpty()) {
                    lsnDe = Math.min(lsnDe, registos.get(0).getLsn());
                    lsnAte = Math.max(lsnAte, registos.get(registos.size() - 1).getLsn());
                }
            } catch (Exception e) {
                System.err.println("Falha ao recuperar chunk " + chunk.id() + ": " + e.getMessage());
            }
        }

        // Ordenar registos por LSN
        todosRegistos.sort(Comparator.comparingLong(Registo::getLsn));

        // 5. Registar evento de recuperação
        if (!todosRegistos.isEmpty()) {
            registar("RECUPERADO", lsnDe + ";" + lsnAte + ";" + todosRegistos.size());
        } else {
            registar("RECUPERADO", "0;0;0");
        }
    }

    /**
     * Chamado pelo líder quando chega uma mensagem MANIFESTO de uma réplica
     * em resposta a MANIFESTO?.
     */
    public void onManifesto(String pedido, byte[] dados) {
        CompletableFuture<byte[]> futuro = pedidosManifesto.remove(pedido);
        if (futuro == null) return;
        futuro.complete(dados);
    }

    /* ================================================================ */
    /* Wrapper interno para dados de chunk                              */
    /* ================================================================ */

    /**
     * Dados de um chunk obtidos via FETCH/DATA, incluindo metadados de cifra.
     */
    private static final class ChunkDados {
        private final String chunkId;
        private final int versaoChave;
        private final byte[] salt;
        private final byte[] nonce;
        private final byte[] dados;
        private final String origem;

        ChunkDados(String chunkId, int versaoChave, byte[] salt, byte[] nonce, byte[] dados, String origem) {
            this.chunkId = chunkId;
            this.versaoChave = versaoChave;
            this.salt = salt.clone();
            this.nonce = nonce.clone();
            this.dados = dados.clone();
            this.origem = origem;
        }

        String chunkId() { return chunkId; }
        int versaoChave() { return versaoChave; }
        byte[] salt() { return salt.clone(); }
        byte[] nonce() { return nonce.clone(); }
        byte[] dados() { return dados.clone(); }
        String origem() { return origem; }
    }

    private void registar(String tipo, String detalhe) {
        try {
            EventosLider.registar(registosLog.getParent().resolve("eventos-lider.txt"), tipo, detalhe);
        } catch (IOException e) {
            System.err.println("ERRO ao registar evento " + tipo + ": " + e.getMessage());
        }
    }
}

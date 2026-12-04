package tpf;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Recuperacao parcial dos chunks a partir das replicas autenticadas. */
public final class Recovery {
    public record Resultado(List<Registo> registos, List<String> replicasUsadas,
                            List<String> falhasIntegridade, List<String> lsnEmFalta) {
        public Resultado {
            registos = List.copyOf(registos);
            replicasUsadas = List.copyOf(replicasUsadas);
            falhasIntegridade = List.copyOf(falhasIntegridade);
            lsnEmFalta = List.copyOf(lsnEmFalta);
        }
    }

    private record Pedido(String replica, String chunkId, CompletableFuture<Sealed> resposta) { }
    private record ChunkRecuperado(Sealed sealed, String replica, List<Registo> registos) { }

    private final Catalog catalogo;
    private final ReplicaRegistry replicas;
    private final PubSubHub hub;
    private final ChunkCrypto crypto;
    private final Path eventos;
    private final ConcurrentHashMap<String, Pedido> pedidos = new ConcurrentHashMap<>();

    public Recovery(Catalog catalogo, ReplicaRegistry replicas, PubSubHub hub,
                    ChunkCrypto crypto, Path pastaDados) {
        this.catalogo = catalogo;
        this.replicas = replicas;
        this.hub = hub;
        this.crypto = crypto;
        this.eventos = pastaDados.toAbsolutePath().resolve("eventos-lider.txt");
    }

    public Recovery(Catalog catalogo, ReplicaRegistry replicas, PubSubHub hub,
                    byte[] masterKey, Path pastaDados) {
        this(catalogo, replicas, hub, new ChunkCrypto(masterKey), pastaDados);
    }

    public List<Registo> recuperar(long lsnDe, long lsnAte) throws IOException {
        return recuperarDetalhada(lsnDe, lsnAte).registos();
    }

    public Resultado recuperarDetalhada(long lsnDe, long lsnAte) throws IOException {
        if (lsnDe <= 0 || lsnAte < lsnDe) {
            throw new IllegalArgumentException("Intervalo LSN inválido");
        }

        List<Registo> recuperados = new ArrayList<>();
        List<String> usadas = new ArrayList<>();
        List<String> integridade = new ArrayList<>();
        List<String> chunksCobertos = new ArrayList<>();

        for (EntradaCatalogo entrada : catalogo.chunksEntre(lsnDe, lsnAte)) {
            ChunkSelado chunk = entrada.chunk();
            long intersecaoDe = Math.max(lsnDe, chunk.lsnDe());
            long intersecaoAte = Math.min(lsnAte, chunk.lsnAte());
            chunksCobertos.add(intersecaoDe + ".." + intersecaoAte);

            ChunkRecuperado obtido = pedirChunk(entrada, integridade);
            if (obtido == null) {
                evento("ERRO", "chunkId=" + chunk.id() + ";lsn=" + intersecaoDe + ".." + intersecaoAte);
                continue;
            }

            usadas.add(obtido.replica());
            for (Registo registo : obtido.registos()) {
                if (registo.getLsn() >= lsnDe && registo.getLsn() <= lsnAte) recuperados.add(registo);
            }
        }

        recuperados.sort(Comparator.comparingLong(Registo::getLsn));
        List<String> emFalta = calcularLsnEmFalta(lsnDe, lsnAte, recuperados);
        if (chunksCobertos.isEmpty() || !emFalta.isEmpty()) {
            evento("ERRO", "lsnEmFalta=" + String.join(",", emFalta));
        }
        return new Resultado(recuperados, usadas.stream().distinct().toList(), integridade, emFalta);
    }

    private ChunkRecuperado pedirChunk(EntradaCatalogo entrada, List<String> falhas) throws IOException {
        Set<String> catalogadas = entrada.replicas();
        List<ReplicaRegistry.Replica> candidatas = replicas.snapshot().stream()
                .filter(replica -> catalogadas.contains(replica.id()))
                .filter(replica -> replica.estado() != HeartbeatMonitor.Estado.MORTA)
                .sorted(Comparator.comparingLong(ReplicaRegistry.Replica::ultimoHeartbeatNanos).reversed())
                .toList();
        for (ReplicaRegistry.Replica replica : candidatas) {
            String pedidoId = UUID.randomUUID().toString();
            CompletableFuture<Sealed> resposta = new CompletableFuture<>();
            Pedido pedido = new Pedido(replica.id(), entrada.chunk().id(), resposta);
            pedidos.put(pedidoId, pedido);

            boolean publicado = hub.publish(Wire.topicReplica(replica.id()),
                    new MensagemWire(MensagemWire.Tipo.FETCH,
                            List.of(pedidoId, entrada.chunk().id())).encode());
            if (!publicado) {
                pedidos.remove(pedidoId, pedido);
                continue;
            }

            try {
                Sealed sealed = resposta.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                List<Registo> registos = abrirChunk(sealed, entrada.chunk());
                return new ChunkRecuperado(sealed, replica.id(), registos);
            } catch (TimeoutException e) {
                // Sem DATA dentro do prazo: tenta a réplica seguinte, sem marcar integridade.
            } catch (ExecutionException | IOException | java.security.GeneralSecurityException e) {
                String falha = entrada.chunk().id() + "@" + replica.id();
                falhas.add(falha);
                evento("INTEGRIDADE", entrada.chunk().id() + ";" + replica.id());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Recuperação interrompida", e);
            } finally {
                pedidos.remove(pedidoId, pedido);
            }
        }

        return null;
    }

    List<Registo> abrirChunk(Sealed sealed, ChunkSelado metadados)
            throws IOException, java.security.GeneralSecurityException {
        if (!ChunkCrypto.hash(sealed.ciphertext()).equals(sealed.id())) {
            throw new java.security.GeneralSecurityException("Hash do chunk inválido");
        }
        byte[] claro = crypto.open(sealed);
        List<Registo> registos = Chunk.abrir(claro);
        if (registos.isEmpty()
                || registos.get(0).getLsn() != metadados.lsnDe()
                || registos.get(registos.size() - 1).getLsn() != metadados.lsnAte()) {
            throw new IOException("LSNs recuperados não correspondem ao catálogo");
        }
        for (int i = 1; i < registos.size(); i++) {
            if (registos.get(i).getLsn() != registos.get(i - 1).getLsn() + 1) {
                throw new IOException("Sequência LSN inválida no chunk");
            }
        }
        return registos;
    }

    /** Recebe DATA apenas quando identidade, pedido e chunk correspondem à ligação autenticada. */
    public void onData(String identidadeAutenticada, List<String> campos) {
        if (campos.size() != 7 || !identidadeAutenticada.equals(campos.get(0))) return;
        Pedido pedido = pedidos.get(campos.get(1));
        if (pedido == null || !pedido.replica().equals(identidadeAutenticada)
                || !pedido.chunkId().equals(campos.get(2))) return;

        try {
            int versaoChave = Integer.parseInt(campos.get(3));
            byte[] salt = Base64.getDecoder().decode(campos.get(4));
            byte[] nonce = Base64.getDecoder().decode(campos.get(5));
            byte[] dados = Base64.getDecoder().decode(campos.get(6));
            pedido.resposta().complete(new Sealed(campos.get(2), versaoChave, salt, nonce, dados));
        } catch (IllegalArgumentException e) {
            pedido.resposta().completeExceptionally(e);
        }
    }

    private static List<String> calcularLsnEmFalta(long de, long ate, List<Registo> registos) {
        List<String> falta = new ArrayList<>();
        long seguinte = de;
        for (Registo registo : registos) {
            long lsn = registo.getLsn();
            if (lsn < seguinte) continue;
            if (lsn > seguinte) falta.add(seguinte + ".." + (lsn - 1));
            if (lsn == Long.MAX_VALUE) return falta;
            seguinte = lsn + 1;
        }
        if (seguinte <= ate) falta.add(seguinte + ".." + ate);
        return falta;
    }

    private void evento(String tipo, String detalhe) throws IOException {
        EventosLider.registar(eventos, tipo, detalhe);
    }
}

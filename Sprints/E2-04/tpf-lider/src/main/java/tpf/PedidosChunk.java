package tpf;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.BiPredicate;

/** Correlaciona FETCH/DATA sem bloquear a fila que recebe as respostas. */
public final class PedidosChunk implements AutoCloseable {
    public static final class IntegridadeException extends IOException {
        private final String chunkId;
        private final String replica;
        IntegridadeException(String chunkId, String replica) {
            super("Hash de DATA invalido: " + chunkId + ";" + replica);
            this.chunkId = chunkId; this.replica = replica;
        }
        public String chunkId() { return chunkId; }
        public String replica() { return replica; }
    }
    public record Recebido(Sealed chunk, String replica) { }
    private record Pendente(String replica, String chunkId, CompletableFuture<Recebido> resultado) { }
    private final Map<String, Pendente> pendentes = new ConcurrentHashMap<>();
    private final BiPredicate<String, String> publicar;
    private final BiConsumer<String, String> eventos;
    private final long timeoutMs;
    private volatile boolean fechado;

    public PedidosChunk(BiPredicate<String, String> publicar, BiConsumer<String, String> eventos) {
        this(publicar, eventos, Wire.ACK_TIMEOUT_MS);
    }
    PedidosChunk(BiPredicate<String, String> publicar, BiConsumer<String, String> eventos, long timeoutMs) {
        this.publicar = publicar; this.eventos = eventos; this.timeoutMs = timeoutMs;
    }

    public CompletableFuture<Recebido> pedir(String replica, String chunkId) {
        if (fechado) return CompletableFuture.failedFuture(new IOException("Pedidos encerrados"));
        String pedido = UUID.randomUUID().toString();
        CompletableFuture<Recebido> resultado = new CompletableFuture<>();
        Pendente p = new Pendente(replica, chunkId, resultado);
        pendentes.put(pedido, p);
        resultado.orTimeout(timeoutMs, TimeUnit.MILLISECONDS)
            .whenComplete((valor, erro) -> pendentes.remove(pedido, p));
        if (fechado) resultado.completeExceptionally(new IOException("Pedidos encerrados"));
        try {
            if (!resultado.isDone() && !publicar.test(Wire.topicReplica(replica), Wire.encode(MensagemWire.Tipo.FETCH, pedido, chunkId)))
                resultado.completeExceptionally(new IOException("Replica sem ligacao: " + replica));
        } catch (RuntimeException e) { resultado.completeExceptionally(e); }
        return resultado;
    }

    public CompletableFuture<Recebido> pedirPrimeiroValido(String chunkId, List<String> replicas) {
        if (replicas.isEmpty()) return CompletableFuture.failedFuture(new IOException("Nenhuma copia valida de " + chunkId));
        return pedir(replicas.get(0), chunkId).handle((recebido, erro) -> erro == null
            ? CompletableFuture.completedFuture(recebido)
            : pedirPrimeiroValido(chunkId, replicas.subList(1, replicas.size()))).thenCompose(f -> f);
    }

    public void onData(String idAutenticado, MensagemWire mensagem) {
        if (mensagem.tipo() != MensagemWire.Tipo.DATA) return;
        List<String> c = mensagem.campos();
        Pendente p = pendentes.get(c.get(1));
        if (p == null || !p.replica().equals(idAutenticado) || !idAutenticado.equals(c.get(0))
                || !p.chunkId().equals(c.get(2)) || p.resultado().isDone()) return;
        byte[] dados = Base64.getDecoder().decode(c.get(6));
        try {
            if (!ChunkCrypto.hash(dados).equals(p.chunkId())) {
                eventos.accept("INTEGRIDADE", p.chunkId() + ";" + idAutenticado);
                p.resultado().completeExceptionally(new IntegridadeException(p.chunkId(), idAutenticado));
                return;
            }
            Sealed sealed = new Sealed(c.get(2), Integer.parseInt(c.get(3)),
                Base64.getDecoder().decode(c.get(4)), Base64.getDecoder().decode(c.get(5)), dados);
            p.resultado().complete(new Recebido(sealed, idAutenticado));
        } catch (GeneralSecurityException | IllegalArgumentException e) { p.resultado().completeExceptionally(e); }
    }

    @Override public void close() {
        fechado = true;
        pendentes.values().forEach(p -> p.resultado().completeExceptionally(new IOException("Pedidos encerrados")));
        pendentes.clear();
    }
}

package tpf;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Protege heartbeats, estados e reservas numa única secção sincronizada. */
public final class ReplicaRegistry {
    public enum Estado { VIVA, SUSPEITA, MORTA }
    public static final class Replica {
        public final String id;
        public Estado estado = Estado.MORTA;
        public long quota, usados, reservados, ultimoHb;
        private Replica(String id) { this.id = id; }
        public long livre() { return quota - usados - reservados; }
    }
    private final Map<String, Replica> replicas = new HashMap<>();
    private final java.util.function.Consumer<String> evento;
    public ReplicaRegistry(java.util.function.Consumer<String> evento) { this.evento = evento; }
    public synchronized void onHeartbeat(String id, long usados, long quota, long agora) {
        if (usados < 0 || quota < 0) return;
        Replica r = replicas.computeIfAbsent(id, Replica::new);
        transicao(r, Estado.VIVA);
        r.usados = Math.max(usados, r.usados);
        r.quota = quota;
        r.ultimoHb = agora;
    }
    public synchronized void atualizarEstados(long agora) {
        for (Replica r : replicas.values()) {
            long atraso = agora - r.ultimoHb;
            if (atraso >= Wire.MORTA_MS) transicao(r, Estado.MORTA);
            else if (atraso >= Wire.SUSPEITA_MS) transicao(r, Estado.SUSPEITA);
        }
    }
    private void transicao(Replica r, Estado novo) {
        if (r.estado != novo) {
            evento.accept("ESTADO " + r.id + " " + r.estado + " -> " + novo);
            r.estado = novo;
        }
    }
    public synchronized List<String> reserveAndChoose(String chunkId, long tamanho, int count, Set<String> exclude) {
        List<Placement.Candidate> candidatos = new ArrayList<>();
        for (Replica r : replicas.values()) if (r.estado != Estado.MORTA)
            candidatos.add(new Placement.Candidate(r.id, r.livre()));
        List<String> escolhidas = Placement.choose(chunkId, tamanho, count, candidatos, exclude);
        for (String id : escolhidas) replicas.get(id).reservados += tamanho;
        return escolhidas;
    }
    public synchronized void confirmarReserva(String id, long tamanho) {
        Replica r = replicas.get(id);
        if (r != null && r.reservados >= tamanho) { r.reservados -= tamanho; r.usados += tamanho; }
    }
    public synchronized void libertar(String id, long tamanho) {
        Replica r = replicas.get(id);
        if (r != null) r.reservados = Math.max(0, r.reservados - tamanho);
    }
    public synchronized void remover(String id) { replicas.remove(id); }
    public synchronized List<Replica> snapshot() { return new ArrayList<>(replicas.values()); }
}

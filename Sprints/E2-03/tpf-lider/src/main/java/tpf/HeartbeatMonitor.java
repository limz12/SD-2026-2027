package tpf;

import java.util.concurrent.TimeUnit;

/** Monitor por réplica, adaptado do monitor de partições do E1-COMINDIR04. */
public final class HeartbeatMonitor {
    public enum Estado { VIVA, SUSPEITA, MORTA }

    private final long suspeitaNanos;
    private final long mortaNanos;
    private long ultimoHeartbeatNanos;
    private Estado estado = Estado.MORTA;

    HeartbeatMonitor(long suspeitaMs, long mortaMs) {
        if (suspeitaMs <= 0 || mortaMs <= suspeitaMs) {
            throw new IllegalArgumentException("Os prazos exigem 0 < tpf.suspeita < tpf.morta");
        }
        suspeitaNanos = TimeUnit.MILLISECONDS.toNanos(suspeitaMs);
        mortaNanos = TimeUnit.MILLISECONDS.toNanos(mortaMs);
    }

    // As chamadas ao monitor são serializadas pelo ReplicaRegistry.
    void onHeartbeat(long agoraNanos) {
        ultimoHeartbeatNanos = agoraNanos;
        estado = Estado.VIVA;
    }

    void atualizarEstado(long agoraNanos) {
        if (estado == Estado.MORTA) return;
        long silencio = agoraNanos - ultimoHeartbeatNanos;
        if (silencio >= mortaNanos) {
            estado = Estado.MORTA;
        } else if (silencio >= suspeitaNanos) {
            estado = Estado.SUSPEITA;
        }
    }

    Estado estado() {
        return estado;
    }

    long ultimoHeartbeatNanos() {
        return ultimoHeartbeatNanos;
    }
}

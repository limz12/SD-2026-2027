package tpf;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.LongSupplier;

import tpf.HeartbeatMonitor.Estado;

/** Coordena o estado e o espaço das réplicas sob o mesmo bloqueio. */
public final class ReplicaRegistry {
    public record Replica(String id, Estado estado, long quota, long usados, long reservados,
                          long ultimoHeartbeatNanos, long hb, long nChunks, long versaoManifesto,
                          long tempoRespostaMs) { }

    private static final class RegistoReplica {
        private final HeartbeatMonitor monitor = new HeartbeatMonitor(Wire.SUSPEITA_MS, Wire.MORTA_MS);
        private final Map<String, Long> reservas = new HashMap<>();
        private long quota;
        private long usados;
        private long reservados;
        private long hb;
        private long nChunks;
        private long versaoManifesto;

        private long livre() {
            long disponivel = quota - usados;
            return disponivel < Long.MIN_VALUE + reservados ? Long.MIN_VALUE : disponivel - reservados;
        }
    }

    private final Map<String, RegistoReplica> replicas = new TreeMap<>();
    private final Placement placement = new Placement(Wire.ALFA, Wire.MARGEM_BYTES);
    private final Path eventos;
    private final LongSupplier relogioNanos;

    public ReplicaRegistry(Path pastaDados) {
        this(pastaDados, System::nanoTime);
    }

    ReplicaRegistry(Path pastaDados, LongSupplier relogioNanos) {
        if (Wire.SUSPEITA_MS >= Wire.MORTA_MS) {
            throw new IllegalArgumentException("tpf.suspeita deve ser inferior a tpf.morta");
        }
        eventos = pastaDados.resolve("eventos-lider.txt");
        this.relogioNanos = relogioNanos;
    }

    public synchronized void onHeartbeat(String idAutenticado, MensagemWire mensagem) {
        onHeartbeat(idAutenticado, mensagem, System.currentTimeMillis());
    }

    public synchronized void onHeartbeat(String idAutenticado, MensagemWire mensagem, long rececaoMs) {
        if (mensagem.tipo() != MensagemWire.Tipo.HB || !idAutenticado.equals(mensagem.campos().get(0))) {
            throw new IllegalArgumentException("HB incompatível com a identidade autenticada");
        }
        boolean completo = mensagem.campos().size() == 6;
        long usados = Long.parseLong(mensagem.campos().get(completo ? 3 : 1));
        long quota = Long.parseLong(mensagem.campos().get(2));
        if (usados < 0 || quota < 0) throw new IllegalArgumentException("Ocupação ou quota inválida");

        boolean conhecida = replicas.containsKey(idAutenticado);
        RegistoReplica replica = replicas.computeIfAbsent(idAutenticado, ignorada -> new RegistoReplica());
        Estado anterior = replica.monitor.estado();
        // O transporte entrega por ordem os ACK e os HB desta ligação. O HB substitui
        // a estimativa de ocupação, mas deixa intactas as reservas de outros chunks.
        replica.usados = usados;
        replica.quota = quota;
        if (completo) {
            replica.hb = Long.parseLong(mensagem.campos().get(1));
            replica.nChunks = Long.parseLong(mensagem.campos().get(4));
            replica.versaoManifesto = Long.parseLong(mensagem.campos().get(5));
        }
        if (completo) replica.monitor.onHeartbeat(relogioNanos.getAsLong(), replica.hb, rececaoMs);
        else replica.monitor.onHeartbeat(relogioNanos.getAsLong());
        registarTransicao(idAutenticado, anterior, replica.monitor.estado());
        if (conhecida && anterior == Estado.MORTA) registarEvento("REGRESSO", idAutenticado);
    }

    public synchronized void onInventario(String id) {
        boolean conhecida = replicas.containsKey(id);
        RegistoReplica replica = replicas.computeIfAbsent(id, ignorada -> new RegistoReplica());
        replica.monitor.atualizarEstado(relogioNanos.getAsLong());
        Estado anterior = replica.monitor.estado();
        replica.monitor.onHeartbeat(relogioNanos.getAsLong());
        registarTransicao(id, anterior, Estado.VIVA);
        if (conhecida && anterior == Estado.MORTA) registarEvento("REGRESSO", id);
    }

    public synchronized void atualizarEstados() {
        atualizarEstados(relogioNanos.getAsLong());
    }

    /** Recebe um instante do mesmo relógio monotónico usado para guardar os heartbeats. */
    public synchronized void atualizarEstados(long agoraNanos) {
        replicas.forEach((id, replica) -> {
            Estado anterior = replica.monitor.estado();
            replica.monitor.atualizarEstado(agoraNanos);
            registarTransicao(id, anterior, replica.monitor.estado());
        });
    }

    public synchronized List<String> reserveAndChoose(String chunkId, long tamanho, int count, Set<String> exclude) {
        if (tamanho <= 0) throw new IllegalArgumentException("A reserva deve ter tamanho positivo");
        atualizarEstados();
        List<Placement.Candidato> candidatas = new ArrayList<>();
        replicas.forEach((id, replica) -> {
            if (replica.monitor.estado() != Estado.MORTA && !replica.reservas.containsKey(chunkId)) {
                candidatas.add(new Placement.Candidato(id, replica.livre()));
            }
        });

        List<String> escolhidas = placement.choose(chunkId, tamanho, count, candidatas, exclude);
        for (String id : escolhidas) {
            RegistoReplica replica = replicas.get(id);
            replica.reservas.put(chunkId, tamanho);
            replica.reservados += tamanho;
        }
        return escolhidas;
    }

    /** Converte a reserva específica em bytes usados. Devolve false se já não estiver pendente. */
    public synchronized boolean confirmarReserva(String id, String chunkId) {
        RegistoReplica replica = replicas.get(id);
        long tamanho = retirarReserva(replica, chunkId);
        if (tamanho == 0) return false;

        replica.usados += Math.min(tamanho, Long.MAX_VALUE - replica.usados);
        return true;
    }

    public synchronized boolean libertar(String id, String chunkId) {
        return retirarReserva(replicas.get(id), chunkId) != 0;
    }

    synchronized void remover(String id) {
        replicas.remove(id);
    }

    public synchronized List<Replica> snapshot() {
        atualizarEstados();
        return replicas.entrySet().stream().map(entrada -> {
            RegistoReplica replica = entrada.getValue();
            return new Replica(entrada.getKey(), replica.monitor.estado(), replica.quota, replica.usados,
                    replica.reservados, replica.monitor.ultimoHeartbeatNanos(),
                    replica.hb, replica.nChunks, replica.versaoManifesto, replica.monitor.tempoRespostaMs());
        }).toList();
    }

    private static long retirarReserva(RegistoReplica replica, String chunkId) {
        if (replica == null) return 0;
        Long tamanho = replica.reservas.remove(chunkId);
        if (tamanho == null) return 0;
        replica.reservados -= tamanho;
        return tamanho;
    }

    private void registarTransicao(String id, Estado anterior, Estado atual) {
        if (anterior == atual) return;
        String detalhe = id + " " + anterior + " -> " + atual;
        registarEvento("ESTADO", detalhe);
        if (atual == Estado.SUSPEITA || atual == Estado.MORTA) registarEvento(atual.name(), id);
    }

    private void registarEvento(String tipo, String detalhe) {
        try {
            EventosLider.registar(eventos, tipo, detalhe);
        } catch (IOException e) {
            System.err.println("ERRO ao escrever ESTADO " + detalhe + ": " + e.getMessage());
        }
    }
}

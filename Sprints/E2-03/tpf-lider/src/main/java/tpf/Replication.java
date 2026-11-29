package tpf;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Coordena rondas de STORE e valida ACK contra envios pendentes. */
public final class Replication implements AutoCloseable {
    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final PubSubHub hub;
    private final Path selados;
    private final Map<String, Set<String>> tentadas = new HashMap<>();
    private final Map<String, Set<String>> pendentes = new HashMap<>();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private final java.util.function.Consumer<String> evento;
    public Replication(Path dados) throws IOException {
        evento = s -> { try { java.nio.file.Files.writeString(dados.resolve("eventos-lider.txt"),
                System.currentTimeMillis() + ";" + s + "\n", java.nio.file.StandardOpenOption.CREATE,
                java.nio.file.StandardOpenOption.APPEND); } catch (IOException e) { System.err.println(e.getMessage()); } };
        catalog = new Catalog(dados.resolve("catalogo.txt"));
        registry = new ReplicaRegistry(evento);
        selados = dados.resolve("selados");
        hub = new PubSubHub(dados, this::onMessage, evento);
        hub.start();
        timer.scheduleAtFixedRate(() -> registry.atualizarEstados(System.currentTimeMillis()),
                Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
    }
    public PubSubHub hub() { return hub; }
    public Catalog catalog() { return catalog; }
    public ReplicaRegistry registry() { return registry; }
    public synchronized void selado(String id, long de, long ate, long tamanho) throws IOException {
        catalog.adicionar(id, de, ate, tamanho);
        ronda(id, tamanho, 1);
    }
    private synchronized void ronda(String id, long tamanho, int numero) throws IOException {
        if (numero > Wire.MAX_RONDAS || catalog.copias(id).size() >= Wire.R) return;
        evento.accept("RONDA " + id + " " + numero);
        Set<String> tent = tentadas.computeIfAbsent(id, k -> new HashSet<>());
        var escolhidas = registry.reserveAndChoose(id, tamanho, Wire.R - catalog.copias(id).size(), tent);
        if (escolhidas.size() < Wire.R - catalog.copias(id).size())
            evento.accept("SUBREPLICADO " + id + " " + (catalog.copias(id).size() + escolhidas.size()) + "/" + Wire.R);
        tent.addAll(escolhidas);
        Set<String> espera = pendentes.computeIfAbsent(id, k -> new HashSet<>());
        byte[] bin = java.nio.file.Files.readAllBytes(selados.resolve(id + ".bin"));
        byte[] hdr = java.nio.file.Files.readAllBytes(selados.resolve(id + ".hdr"));
        String store = "STORE;" + id + ";" + Base64.getEncoder().encodeToString(hdr) + ";"
                + Base64.getEncoder().encodeToString(bin);
        for (String replica : escolhidas) {
            espera.add(replica);
            try {
                hub.publish("tpf-r-" + replica, store);
                evento.accept("STORE " + id + " -> " + replica);
            } catch (RuntimeException e) {
                evento.accept("ERRO STORE " + id + " " + replica + " " + e.getMessage());
            }
        }
        timer.schedule(() -> {
            synchronized (this) {
                for (String replica : espera) registry.libertar(replica, tamanho);
                espera.clear();
                try { ronda(id, tamanho, numero + 1); } catch (IOException e) { evento.accept("ERRO " + e.getMessage()); }
            }
        }, Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }
    private synchronized void onMessage(String autenticado, String msg) {
        String[] p = msg.split(";", -1);
        if (p.length == 4 && p[0].equals("HB") && p[1].equals(autenticado)) {
            try { registry.onHeartbeat(autenticado, Long.parseLong(p[2]), Long.parseLong(p[3]), System.currentTimeMillis()); }
            catch (NumberFormatException e) { evento.accept("ERRO HB"); }
        } else if (p.length == 4 && p[0].equals("ACK")) {
            String id = p[2];
            Set<String> espera = pendentes.get(id);
            if (!p[1].equals(autenticado) || !id.equals(p[3]) || espera == null || !espera.contains(autenticado)) {
                evento.accept("ACK-REJEITADO " + id + " " + autenticado + " inválido"); return;
            }
            try {
                Catalog.EntradaCatalogo e = catalog.entradas().stream().filter(x -> x.id.equals(id)).findFirst().orElseThrow();
                if (catalog.confirmar(id, autenticado)) {
                    espera.remove(autenticado);
                    registry.confirmarReserva(autenticado, e.tamanho);
                    evento.accept("ACK " + id + " " + autenticado);
                    if (e.estado.equals("DURAVEL")) evento.accept("DURAVEL " + id);
                }
            } catch (Exception e) { evento.accept("ERRO " + e.getMessage()); }
        }
    }
    public String estado() {
        StringBuilder b = new StringBuilder();
        for (var r : registry.snapshot()) b.append(r.id).append(' ').append(r.estado).append(' ')
                .append(r.usados).append('/').append(r.quota).append(" chunks=")
                .append(catalog.entradas().stream().filter(e -> e.replicas.contains(r.id)).count()).append('\n');
        long duravel = catalog.entradas().stream().filter(e -> e.estado.equals("DURAVEL")).count();
        long sub = catalog.entradas().stream().filter(e -> e.replicas.size() < Wire.R).count();
        return b + "SELADO=" + (catalog.entradas().size() - duravel) + " DURAVEL=" + duravel + " SUBREPLICADO=" + sub;
    }
    @Override public void close() throws InterruptedException { timer.shutdownNow(); hub.stop(); }
}

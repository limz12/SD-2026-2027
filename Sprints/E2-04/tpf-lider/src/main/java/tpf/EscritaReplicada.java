package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;

import tpf.EntradaCatalogo.Estado;

/** Processa selagens, publicações das réplicas e prazos de ACK em sequência. */
public final class EscritaReplicada implements AutoCloseable {
    record EstadoReplicacao(Set<String> idsRegistados, List<ReplicaRegistry.Replica> replicas,
                           List<EntradaCatalogo> chunks, int r, long versaoManifesto, int reparacoesEmCurso) { }

    private static final class EscritaChunk {
        private EntradaCatalogo entrada;
        private final Set<String> tentadas;
        private final Set<String> pendentes = new HashSet<>();
        private int ronda;
        private String origem;
        private ScheduledFuture<?> prazo;

        private EscritaChunk(EntradaCatalogo entrada) {
            this.entrada = entrada;
            tentadas = new HashSet<>(entrada.replicas());
        }

        private String id() {
            return entrada.chunk().id();
        }
    }

    private final Path selados;
    private final Path eventos;
    private final Catalog catalogo;
    private final ReplicaRegistry replicas;
    private final ScheduledThreadPoolExecutor fila;
    // Só a thread da fila acede às escritas em curso e ao publicador.
    private final Map<String, EscritaChunk> emCurso = new LinkedHashMap<>();
    private BiPredicate<String, String> publicar;
    private Recovery recovery;
    private long versaoRecuperada;
    void definirVersaoManifesto(long versao) { versaoRecuperada = versao; r = catalogo.r(); }
    long versaoRecuperada() { return versaoRecuperada; }
    private int r = Wire.R;
    private Reconciler reconciler;
    public Recovery configurarRecuperacao(byte[] chave, BiPredicate<String, String> publicador) {
        recovery = new Recovery(selados.getParent(), catalogo, replicas, chave);
        recovery.iniciar(publicador);
        return recovery;
    }
    public Recovery recovery() { return recovery; }
    CompletableFuture<Void> configurarR(int novoR) {
        return consultar(() -> {
            catalogo.configurarR(novoR);
            r = novoR;
            if (reconciler != null) reconciler.solicitarRonda();
            return null;
        });
    }
    int r() { return r; }
    Catalog catalogo() { return catalogo; }
    ReplicaRegistry registry() { return replicas; }
    Path pastaDados() { return selados.getParent(); }
    BiPredicate<String, String> publicador() { return publicar; }
    void naFila(Runnable tarefa) { executar(tarefa); }
    boolean emCurso(String id) { return emCurso.containsKey(id); }
    void reparar(EntradaCatalogo entrada, String origem) {
        if (emCurso.containsKey(entrada.chunk().id())) return;
        EscritaChunk escrita = new EscritaChunk(entrada);
        escrita.origem = origem;
        emCurso.put(entrada.chunk().id(), escrita);
        iniciarRonda(escrita);
    }

    public EscritaReplicada(Path pastaDados) throws IOException {
        selados = pastaDados.resolve("selados");
        eventos = pastaDados.resolve("eventos-lider.txt");
        catalogo = new Catalog(pastaDados);
        r = catalogo.r();
        replicas = new ReplicaRegistry(pastaDados);
        fila = new ScheduledThreadPoolExecutor(1, tarefa -> new Thread(tarefa, "tpf-escrita-replicada"));
        fila.setRemoveOnCancelPolicy(true);
        fila.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    public void iniciar(BiPredicate<String, String> publicador) {
        executar(() -> {
            if (publicar != null) return;
            publicar = publicador;
            reconciler = new Reconciler(this);
            for (EntradaCatalogo entrada : catalogo.snapshot()) reconciler.precalcular(entrada.chunk());
            reconciler.iniciar();
            for (EscritaChunk escrita : List.copyOf(emCurso.values())) iniciarRonda(escrita);
            if (!fila.isShutdown()) {
                fila.scheduleWithFixedDelay(replicas::atualizarEstados, Wire.PERIODO_HB_MS,
                        Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
            }
        });
    }

    /** A thread de selagem só submete metadados. Catálogo, publicações e prazos usam a fila. */
    public void submeter(ChunkSelado chunk) {
        executar(() -> {
            try {
                EntradaCatalogo entrada = catalogo.adicionar(chunk);
                if (reconciler != null) reconciler.precalcular(chunk);
                if (catalogo.copiasNaoMortas(chunk.id(), replicas).size() >= r
                        || emCurso.containsKey(chunk.id()) || fila.isShutdown()) return;
                EscritaChunk escrita = new EscritaChunk(entrada);
                emCurso.put(chunk.id(), escrita);
                if (publicar != null) iniciarRonda(escrita);
            } catch (IOException e) {
                evento("ERRO", "Catálogo " + chunk.id() + " " + e.getMessage());
            }
        });
    }

    void receber(PubSubHub.Publicacao publicacao) {
        executar(() -> {
            if (!publicacao.autorizada().getAsBoolean()) return;
            String idAutenticado = publicacao.id();
            String texto = publicacao.mensagem();
            try {
                MensagemWire mensagem = MensagemWire.decode(texto);
                switch (mensagem.tipo()) {
                    case ACK -> confirmar(idAutenticado, mensagem.campos());
                    case HB -> {
                        boolean regressou = replicas.snapshot().stream().anyMatch(replica ->
                                replica.id().equals(idAutenticado)
                                        && replica.estado() == HeartbeatMonitor.Estado.MORTA);
                        replicas.onHeartbeat(idAutenticado, mensagem);
                        if (regressou) evento("REGRESSO", idAutenticado);
                    }
                    case DATA -> { if (recovery != null) recovery.onData(idAutenticado, mensagem.campos()); }
                    case MANIFESTO -> { if (recovery != null) recovery.onManifesto(idAutenticado, mensagem.campos()); }
                    case POSSE -> { if (reconciler != null) reconciler.onPosse(idAutenticado, mensagem.campos()); }
                    case INVENTARIO -> {
                        if (!idAutenticado.equals(mensagem.campos().get(0))) {
                            evento("ERRO", "INVENTARIO com identidade incompatível de " + idAutenticado);
                        } else {
                            String lista = mensagem.campos().get(mensagem.campos().size() - 1);
                            int total = lista.isBlank() ? 0 : lista.split(",", -1).length;
                            if (mensagem.campos().size() == 4
                                    && Integer.parseInt(mensagem.campos().get(2)) != total)
                                throw new IllegalArgumentException("Contagem do inventário inválida");
                            evento("INVENTARIO", idAutenticado + " " + total);
                            if (recovery != null && recovery.emRecuperacaoTotal())
                                recovery.onInventario(idAutenticado, mensagem.campos());
                            else if (reconciler != null) reconciler.onInventario(idAutenticado, lista);
                        }
                    }
                    default -> evento("ERRO", "Mensagem inesperada de " + idAutenticado + " em tpf-lider");
                }
            } catch (IllegalArgumentException e) {
                if (texto.startsWith("ACK;") || texto.equals("ACK")) {
                    rejeitar("-", idAutenticado, "formato-invalido");
                } else {
                    evento("ERRO", "Mensagem inválida de " + idAutenticado + " em tpf-lider");
                }
            }
        });
    }

    CompletableFuture<EstadoReplicacao> estado(PubSubHub hub) {
        return consultar(() -> new EstadoReplicacao(hub.idsRegistados(), replicas.snapshot(), catalogo.snapshot(),
                r, reconciler == null ? 0 : reconciler.versao(), emCurso.size()));
    }

    CompletableFuture<String> gerarToken(PubSubHub hub) {
        return consultar(hub::gerarToken);
    }

    CompletableFuture<Boolean> removerReplica(PubSubHub hub, String id) {
        return consultar(() -> {
            if (!hub.revogar(id)) return false;
            replicas.remover(id);
            emCurso.values().forEach(escrita -> escrita.pendentes.remove(id));
            return true;
        });
    }

    private <T> CompletableFuture<T> consultar(Callable<T> operacao) {
        CompletableFuture<T> resultado = new CompletableFuture<>();
        try {
            fila.execute(() -> {
                try {
                    resultado.complete(operacao.call());
                } catch (Exception e) {
                    resultado.completeExceptionally(e);
                }
            });
        } catch (RejectedExecutionException e) {
            resultado.completeExceptionally(e);
        }
        return resultado;
    }

    private void iniciarRonda(EscritaChunk escrita) {
        if (fila.isShutdown()) return;
        String id = escrita.id();
        int faltam = r - catalogo.copiasNaoMortas(id, replicas).size();
        if (faltam <= 0) { emCurso.remove(id); return; }
        escrita.ronda++;
        evento("RONDA", id + " " + escrita.ronda);
        List<String> escolhidas = replicas.reserveAndChoose(id, escrita.entrada.chunk().tamanho(), faltam, escrita.tentadas);
        escrita.tentadas.addAll(escolhidas);

        if (!escolhidas.isEmpty()) {
            String store;
            try {
                store = mensagemStore(escrita.entrada.chunk());
            } catch (IOException e) {
                escolhidas.forEach(replica -> replicas.libertar(replica, id));
                emCurso.remove(id);
                evento("ERRO", "Leitura do chunk " + id + " " + e.getMessage());
                subreplicado(escrita);
                return;
            }
            for (String replica : escolhidas) {
                if (enviar(replica, store)) {
                    escrita.pendentes.add(replica);
                    evento("STORE", id + " -> " + replica);
                    if (escrita.origem != null) evento("REPARACAO", id + ";" + escrita.origem + ";" + replica);
                } else {
                    replicas.libertar(replica, id);
                }
            }
        }
        if (escrita.pendentes.size() < faltam) subreplicado(escrita);
        if (!fila.isShutdown()) {
            escrita.prazo = fila.schedule(() -> expirar(escrita), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        }
    }

    private boolean enviar(String replica, String store) {
        try {
            return publicar.test(Wire.topicReplica(replica), store);
        } catch (RuntimeException e) {
            evento("ERRO", "Falha de publicação STORE para " + replica + " " + e.getClass().getSimpleName());
            return false;
        }
    }

    private String mensagemStore(ChunkSelado chunk) throws IOException {
        byte[] bin = Files.readAllBytes(selados.resolve(chunk.id() + ".bin"));
        if (bin.length != chunk.tamanho()) throw new IOException("Tamanho do .bin difere do catálogo");
        byte[] hdr = Files.readAllBytes(selados.resolve(chunk.id() + ".hdr"));
        Base64.Encoder base64 = Base64.getEncoder();
        return new MensagemWire(MensagemWire.Tipo.STORE,
                List.of(chunk.id(), base64.encodeToString(hdr), base64.encodeToString(bin))).encode();
    }

    private void confirmar(String idAutenticado, List<String> campos) {
        String replica = campos.get(0);
        String chunk = campos.get(1);
        if (!chunk.matches("[0-9a-f]{64}") || !chunk.equals(campos.get(2))) {
            rejeitar(chunk.matches("[0-9a-f]{64}") ? chunk : "-", idAutenticado, "hash-invalido");
            return;
        }
        if (!replica.equals(idAutenticado)) {
            rejeitar(chunk, idAutenticado, "identidade-incompativel");
            return;
        }
        EscritaChunk escrita = emCurso.get(chunk);
        if (escrita == null || !escrita.pendentes.contains(replica)) {
            rejeitar(chunk, idAutenticado, "sem-STORE-pendente");
            return;
        }

        Estado anterior = escrita.entrada.estado();
        try {
            escrita.entrada = catalogo.confirmar(chunk, replica);
        } catch (IOException e) {
            evento("ERRO", "Confirmação de " + chunk + " em " + replica + " " + e.getMessage());
            return;
        }
        replicas.confirmarReserva(replica, chunk);
        escrita.pendentes.remove(replica);
        evento("ACK", chunk + " " + replica);
        if (anterior == Estado.SELADO && escrita.entrada.estado() == Estado.DURAVEL) {
            evento("DURAVEL", chunk);
        }
        if (catalogo.copiasNaoMortas(chunk, replicas).size() >= r) {
            if (escrita.prazo != null) escrita.prazo.cancel(false);
            emCurso.remove(chunk);
        }
    }

    private void rejeitar(String chunk, String id, String motivo) {
        evento("ACK-REJEITADO", chunk + " " + id + " " + motivo);
    }

    private void expirar(EscritaChunk escrita) {
        libertarPendentes(escrita);
        if (escrita.ronda < Wire.MAX_RONDAS) {
            iniciarRonda(escrita);
        } else {
            subreplicado(escrita);
            emCurso.remove(escrita.id());
        }
    }

    private void libertarPendentes(EscritaChunk escrita) {
        escrita.pendentes.forEach(id -> replicas.libertar(id, escrita.id()));
        escrita.pendentes.clear();
    }

    private void subreplicado(EscritaChunk escrita) {
        evento("SUBREPLICADO", escrita.id() + " " + escrita.entrada.replicas().size() + "/" + Wire.R);
    }

    private void evento(String tipo, String detalhe) {
        try {
            EventosLider.registar(eventos, tipo, detalhe);
        } catch (IOException e) {
            System.err.println("ERRO ao escrever " + tipo + " " + detalhe + ": " + e.getMessage());
        }
    }

    private void executar(Runnable tarefa) {
        try {
            fila.execute(tarefa);
        } catch (RejectedExecutionException e) {
            if (!fila.isShutdown()) throw e;
        }
    }

    @Override
    public void close() throws IOException {
        if (reconciler != null) reconciler.close();
        fila.shutdown();
        try {
            if (!fila.awaitTermination(30, TimeUnit.SECONDS)) {
                throw new IOException("A fila de escrita replicada ainda tem operações em curso");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Encerramento da escrita replicada interrompido", e);
        }
        emCurso.values().forEach(this::libertarPendentes);
        emCurso.clear();
    }
}

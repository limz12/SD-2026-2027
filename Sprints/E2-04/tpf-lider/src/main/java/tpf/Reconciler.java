package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.BiPredicate;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/** Mantem R copias; nao bloqueia o executor a aguardar respostas da rede. */
public final class Reconciler implements AutoCloseable {
    @FunctionalInterface interface Reparador {
        CompletableFuture<Boolean> reparar(EntradaCatalogo entrada, Sealed dados, String origem);
    }
    private record Falta(EntradaCatalogo entrada, int copias) { }
    private record Prova(String replica, DesafiosPosse.Desafio desafio, ScheduledFuture<?> prazo) { }
    private final Path selados;
    private final Catalog catalogo;
    private final ReplicaRegistry registry;
    private final ChunkCrypto crypto;
    private final DesafiosPosse desafios;
    private final PedidosChunk pedidos;
    private final Reparador reparar;
    private final Predicate<String> emCurso;
    private final BiPredicate<String, String> publicar;
    private final BiConsumer<String, String> evento;
    private final LongSupplier relogio;
    private final long timeoutMs;
    private final Random random = new Random();
    private final ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1,
        tarefa -> new Thread(tarefa, "tpf-reconciliador"));
    private final Set<String> aObter = ConcurrentHashMap.newKeySet();
    // Apenas a thread do reconciliador acede as provas pendentes e aos marcadores de publicacao.
    private final Map<String, Prova> provas = new HashMap<>();
    private long ultimaRevisao = -1;
    private long ultimoManifesto;
    private boolean iniciou;
    private volatile boolean fechando;

    Reconciler(Path pasta, Catalog catalogo, ReplicaRegistry registry, ChunkCrypto crypto,
               DesafiosPosse desafios, PedidosChunk pedidos, Reparador reparar, Predicate<String> emCurso,
               BiPredicate<String, String> publicar, BiConsumer<String, String> evento) {
        this(pasta, catalogo, registry, crypto, desafios, pedidos, reparar, emCurso, publicar, evento,
            System::nanoTime, Wire.ACK_TIMEOUT_MS);
    }
    Reconciler(Path pasta, Catalog catalogo, ReplicaRegistry registry, ChunkCrypto crypto,
               DesafiosPosse desafios, PedidosChunk pedidos, Reparador reparar, Predicate<String> emCurso,
               BiPredicate<String, String> publicar, BiConsumer<String, String> evento,
               LongSupplier relogio, long timeoutMs) {
        selados = pasta.resolve("selados"); this.catalogo = catalogo; this.registry = registry;
        this.crypto = crypto; this.desafios = desafios; this.pedidos = pedidos; this.reparar = reparar;
        this.emCurso = emCurso; this.publicar = publicar; this.evento = evento; this.relogio = relogio;
        this.timeoutMs = timeoutMs;
        executor.setRemoveOnCancelPolicy(true);
        executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    public synchronized void iniciar() {
        if (iniciou || fechando) return;
        iniciou = true;
        executor.scheduleWithFixedDelay(this::rondaInterna, Wire.RECONCILIACAO_MS,
            Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }

    public CompletableFuture<Void> ronda() { return executar(this::rondaInterna); }
    public int pedidosEmCurso() { return aObter.size(); }
    public Set<String> chunksEmReparacao() { return Set.copyOf(aObter); }

    private void rondaInterna() {
        etapa("reparar", this::repararSubreplicados);
        etapa("excesso", this::removerExcesso);
        etapa("posse", this::desafiarPosse);
        etapa("manifesto", this::publicarManifesto);
    }
    @FunctionalInterface private interface Acao { void executar() throws Exception; }
    private void etapa(String nome, Acao acao) {
        if (fechando) return;
        try { acao.executar(); }
        catch (Exception e) { evento.accept("ERRO", "Reconciliacao " + nome + ";" + e.getMessage()); }
    }

    private void repararSubreplicados() {
        int alvo = catalogo.fatorReplicacao();
        PriorityQueue<Falta> fila = new PriorityQueue<>(Comparator.comparingInt(Falta::copias)
            .thenComparingLong(f -> f.entrada().chunk().lsnDe()));
        for (EntradaCatalogo entrada : catalogo.snapshot()) {
            int n = catalogo.copiasNaoMortas(entrada.chunk().id(), registry).size();
            if (n < alvo) {
                evento.accept("SUBREPLICADO", entrada.chunk().id() + ";" + n + ";" + alvo);
                if (!emCurso.test(entrada.chunk().id()) && !aObter.contains(entrada.chunk().id()))
                    fila.add(new Falta(entrada, n));
            }
        }
        for (int i = 0; i < Wire.REPARACOES_POR_RONDA && !fila.isEmpty(); i++) {
            EntradaCatalogo entrada = fila.remove().entrada();
            String id = entrada.chunk().id();
            aObter.add(id);
            Sealed local = lerLocal(entrada);
            if (local != null) {
                enviarReparacao(entrada, local, "lider");
            } else {
                List<String> fontes = registry.snapshot().stream()
                    .filter(r -> r.estado() == HeartbeatMonitor.Estado.VIVA && catalogo.copias(id).contains(r.id()))
                    .map(ReplicaRegistry.Replica::id).sorted().toList();
                pedidos.pedirPrimeiroValido(id, fontes).whenComplete((recebido, erro) -> executar(() -> {
                    if (erro != null) {
                        aObter.remove(id);
                        evento.accept("ERRO", "Sem fonte valida para reparar " + id);
                    } else {
                        enviarReparacao(entrada, recebido.chunk(), recebido.replica());
                    }
                }));
            }
        }
    }

    private Sealed lerLocal(EntradaCatalogo entrada) {
        String id = entrada.chunk().id();
        if (!Files.isRegularFile(selados.resolve(id + ".bin")) || !Files.isRegularFile(selados.resolve(id + ".hdr")))
            return null;
        try {
            Sealed local = Sealed.read(selados, id);
            if (local.ciphertext().length != entrada.chunk().tamanho()) throw new IOException("Tamanho local invalido");
            crypto.open(local);
            return local;
        } catch (IOException | GeneralSecurityException e) {
            evento.accept("INTEGRIDADE", id + ";lider");
            return null;
        }
    }

    private void enviarReparacao(EntradaCatalogo entrada, Sealed dados, String origem) {
        String id = entrada.chunk().id();
        if (dados.ciphertext().length != entrada.chunk().tamanho()) {
            aObter.remove(id);
            evento.accept("INTEGRIDADE", id + ";" + origem);
            return;
        }
        reparar.reparar(entrada, dados, origem).whenComplete((aceite, erro) -> {
            aObter.remove(id);
            if (erro != null) evento.accept("ERRO", "Falha ao iniciar reparacao " + id + ";" + erro.getMessage());
        });
    }

    private void removerExcesso() throws IOException {
        Map<String, ReplicaRegistry.Replica> replicas = new HashMap<>();
        registry.snapshot().forEach(r -> replicas.put(r.id(), r));
        Set<String> naoMortas = replicas.values().stream().filter(r -> r.estado() != HeartbeatMonitor.Estado.MORTA)
            .map(ReplicaRegistry.Replica::id).collect(java.util.stream.Collectors.toSet());
        // O ACK pode acrescentar copias em paralelo; cada decisao usa o catalogo sob o seu monitor.
        for (EntradaCatalogo entrada : catalogo.snapshot()) {
            synchronized (catalogo) {
                int alvo = catalogo.fatorReplicacao();
                String id = entrada.chunk().id();
                List<String> copias = catalogo.copias(id).stream().filter(naoMortas::contains)
                    .sorted(Comparator.comparingLong((String r) -> livre(replicas.get(r))).thenComparing(r -> r)).toList();
                if (copias.size() <= alvo) continue;
                evento.accept("EXCESSO", id + ";" + copias.size() + ";" + alvo);
                int restantes = copias.size();
                for (String replica : copias) {
                    if (restantes <= alvo) break;
                    if (publicar.test(Wire.topicReplica(replica), Wire.encode(MensagemWire.Tipo.DELETE, id))) {
                        catalogo.removerReplica(id, replica);
                        restantes--;
                        evento.accept("REMOVIDO", id + ";" + replica);
                    }
                }
            }
        }
    }
    private static long livre(ReplicaRegistry.Replica r) {
        long n = r.quota() - r.usados();
        return n < Long.MIN_VALUE + r.reservados() ? Long.MIN_VALUE : n - r.reservados();
    }

    /** Executado na fila de rececao, mantendo a ordem entre INVENTARIO e ACK dessa ligacao. */
    public void onInventario(String replica, Set<String> chunkIds) throws IOException {
        for (String id : chunkIds) if (!id.matches("[0-9a-f]{64}")) throw new IOException("Inventario invalido");
        registry.onInventario(replica);
        synchronized (catalogo) {
            for (EntradaCatalogo entrada : catalogo.snapshot()) {
                String id = entrada.chunk().id();
                if (chunkIds.contains(id)) catalogo.adicionarReplica(id, replica);
                else if (entrada.replicas().contains(replica)) catalogo.removerReplica(id, replica);
            }
            for (String id : chunkIds) {
                if (catalogo.entrada(id) == null && publicar.test(Wire.topicReplica(replica), Wire.encode(MensagemWire.Tipo.DELETE, id)))
                    evento.accept("REMOVIDO", id + ";" + replica + ";desconhecido");
            }
        }
        evento.accept("INVENTARIO", replica + ";" + chunkIds.size());
    }

    private void desafiarPosse() throws IOException {
        List<EntradaCatalogo> candidatas = catalogo.snapshot().stream()
            .filter(e -> desafios.temDisponiveis(e.chunk().id()))
            .filter(e -> registry.snapshot().stream().anyMatch(r -> r.estado() == HeartbeatMonitor.Estado.VIVA
                && e.replicas().contains(r.id()))).toList();
        if (candidatas.isEmpty()) return;
        EntradaCatalogo entrada = candidatas.get(random.nextInt(candidatas.size()));
        List<String> replicas = registry.snapshot().stream()
            .filter(r -> r.estado() == HeartbeatMonitor.Estado.VIVA && catalogo.copias(entrada.chunk().id()).contains(r.id()))
            .map(ReplicaRegistry.Replica::id).toList();
        if (replicas.isEmpty()) return;
        String replica = replicas.get(random.nextInt(replicas.size()));
        DesafiosPosse.Desafio d = desafios.consumir(entrada.chunk().id());
        if (d == null) return;
        String pedido = UUID.randomUUID().toString();
        ScheduledFuture<?> prazo;
        try { prazo = executor.schedule(() -> falharPosse(pedido, "timeout"), timeoutMs, TimeUnit.MILLISECONDS); }
        catch (RejectedExecutionException e) { if (fechando) return; throw e; }
        provas.put(pedido, new Prova(replica, d, prazo));
        if (!publicar.test(Wire.topicReplica(replica), Wire.encode(MensagemWire.Tipo.POSSE_PEDIDO, pedido,
                d.chunkId(), Integer.toString(d.inicio()), Integer.toString(d.comprimento()), d.nonce())))
            falharPosse(pedido, "sem-ligacao");
    }

    public CompletableFuture<Void> onPosse(String idAutenticado, MensagemWire mensagem) {
        return executar(() -> {
            List<String> c = mensagem.campos();
            if (mensagem.tipo() != MensagemWire.Tipo.POSSE || !c.get(0).equals(idAutenticado)) return;
            Prova p = provas.get(c.get(1));
            if (p == null || !p.replica().equals(idAutenticado)) return;
            if (!p.desafio().esperado().equals(c.get(2))) falharPosse(c.get(1), "resposta-invalida");
            else { provas.remove(c.get(1)); p.prazo().cancel(false); }
        });
    }

    private void falharPosse(String pedido, String motivo) {
        Prova p = provas.remove(pedido);
        if (p == null) return;
        p.prazo().cancel(false);
        evento.accept("POSSE_FALHOU", p.desafio().chunkId() + ";" + p.replica() + ";" + motivo);
        try { catalogo.removerReplica(p.desafio().chunkId(), p.replica()); }
        catch (IOException e) { evento.accept("ERRO", "Retirar copia apos posse;" + e.getMessage()); }
    }

    private void publicarManifesto() throws IOException, GeneralSecurityException {
        List<String> vivas = registry.snapshot().stream().filter(r -> r.estado() == HeartbeatMonitor.Estado.VIVA)
            .map(ReplicaRegistry.Replica::id).toList();
        if (vivas.isEmpty()) return;
        long agora = relogio.getAsLong();
        MensagemWire manifesto;
        long revisao;
        synchronized (catalogo) {
            if (ultimaRevisao == catalogo.revisao()
                    && agora - ultimoManifesto < TimeUnit.MILLISECONDS.toNanos(Wire.MANIFESTO_MS)) return;
            manifesto = catalogo.criarManifesto(crypto);
            revisao = catalogo.revisao();
        }
        boolean todas = true;
        for (String replica : vivas) todas &= publicar.test(Wire.topicReplica(replica), manifesto.encode());
        if (todas) { ultimaRevisao = revisao; ultimoManifesto = agora; }
        evento.accept("MANIFESTO", manifesto.campos().get(0));
    }

    private CompletableFuture<Void> executar(Runnable acao) {
        CompletableFuture<Void> resultado = new CompletableFuture<>();
        try {
            executor.execute(() -> {
                if (fechando) { resultado.completeExceptionally(new IOException("Reconciliador encerrado")); return; }
                try { acao.run(); resultado.complete(null); }
                catch (Throwable e) { resultado.completeExceptionally(e); }
            });
        } catch (RejectedExecutionException e) { resultado.completeExceptionally(e); }
        return resultado;
    }

    @Override public void close() throws IOException {
        fechando = true;
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
                throw new IOException("Reconciliador ainda ativo");
            }
        } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException("Fecho do reconciliador interrompido", e); }
        provas.values().forEach(p -> p.prazo().cancel(false));
        provas.clear(); aObter.clear();
    }
}

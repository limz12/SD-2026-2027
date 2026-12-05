package tpf;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;
import tpf.EntradaCatalogo.Estado;

/** Serializa STORE, ACK e inventarios; o reconciliador possui um executor independente. */
public final class EscritaReplicada implements AutoCloseable {
    record EstadoReplicacao(Set<String> idsRegistados, List<ReplicaRegistry.Replica> replicas,
                           List<EntradaCatalogo> chunks, int r, int w, long versaoManifesto, int reparacoesEmCurso) { }
    private static final class EscritaChunk {
        private EntradaCatalogo entrada;
        private final Set<String> tentadas;
        private final Set<String> pendentes = new HashSet<>();
        private final Sealed dados;
        private final String origem;
        private int ronda;
        private ScheduledFuture<?> prazo;
        private EscritaChunk(EntradaCatalogo entrada, Sealed dados, String origem) {
            this.entrada = entrada; this.dados = dados; this.origem = origem;
            tentadas = new HashSet<>(entrada.replicas());
        }
        private String id() { return entrada.chunk().id(); }
    }

    private final Path selados;
    private final Path eventos;
    private final Path pastaDados;
    private final Catalog catalogo;
    private final ReplicaRegistry replicas;
    private final DesafiosPosse desafios;
    private final PedidosChunk pedidos;
    private final Reconciler reconciler;
    private final Recovery recovery;
    private final ScheduledThreadPoolExecutor fila;
    // So a fila altera as escritas; o reconciliador apenas consulta containsKey.
    private final Map<String, EscritaChunk> emCurso = new ConcurrentHashMap<>();
    private volatile BiPredicate<String, String> publicar;
    private volatile boolean recuperacaoTotal;
    private boolean iniciouReplicacao;

    public EscritaReplicada(Path pastaDados) throws IOException {
        this(pastaDados, carregarCrypto(pastaDados));
    }
    public EscritaReplicada(Path pastaDados, MasterKey masterKey) throws IOException {
        this(pastaDados, cryptoDaChave(masterKey));
    }
    private static ChunkCrypto cryptoDaChave(MasterKey masterKey) {
        byte[] chave = masterKey.getBytes();
        try { return new ChunkCrypto(chave); }
        finally { Arrays.fill(chave, (byte) 0); }
    }
    EscritaReplicada(Path pastaDados, ChunkCrypto crypto) throws IOException {
        this.pastaDados = pastaDados;
        selados = pastaDados.resolve("selados"); eventos = pastaDados.resolve("eventos-lider.txt");
        catalogo = new Catalog(pastaDados); replicas = new ReplicaRegistry(pastaDados);
        desafios = new DesafiosPosse(pastaDados);
        EventosLider.registar(eventos, "CONFIG_INICIAL", Integer.toString(catalogo.fatorReplicacao()));
        fila = new ScheduledThreadPoolExecutor(1, tarefa -> new Thread(tarefa, "tpf-escrita-replicada"));
        fila.setRemoveOnCancelPolicy(true);
        fila.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        pedidos = new PedidosChunk(this::publicarMensagem, this::evento);
        recovery = new Recovery(catalogo, replicas, pedidos, crypto, this::evento);
        reconciler = new Reconciler(pastaDados, catalogo, replicas, crypto, desafios, pedidos,
            this::reparar, emCurso::containsKey, this::publicarMensagem, this::evento);
    }
    private static ChunkCrypto carregarCrypto(Path dados) throws IOException {
        byte[] chave = Files.readAllBytes(dados.resolve("master.key"));
        try { return new ChunkCrypto(chave); }
        finally { Arrays.fill(chave, (byte) 0); }
    }
    Catalog catalogo() { return catalogo; }
    ReplicaRegistry registry() { return replicas; }
    Reconciler reconciler() { return reconciler; }
    CompletableFuture<Void> aguardarFila() { return consultar(() -> null); }

    public CompletableFuture<Recovery.Resultado> recuperar(long de, long ate) {
        if (recuperacaoTotal) return CompletableFuture.failedFuture(new IOException("Recuperacao total em curso"));
        return recovery.recuperarAsync(de, ate);
    }

    public void prepararRecuperacao(BiPredicate<String, String> publicador, Set<String> registadas) {
        prepararRecuperacao(publicador, registadas, Wire.ESPERA_MANIFESTO_MS, Wire.ACK_TIMEOUT_MS);
    }
    void prepararRecuperacao(BiPredicate<String, String> publicador, Set<String> registadas,
                            long esperaManifestoMs, long esperaInventarioMs) {
        if (publicar != null) throw new IllegalStateException("Transporte ja iniciado");
        recovery.prepararRecuperacaoTotal(new Recovery.ConfiguracaoTotal(pastaDados, registadas,
            this::publicarMensagem, desafios, reconciler::onInventario, esperaManifestoMs, esperaInventarioMs));
        recuperacaoTotal = true;
        publicar = publicador;
    }
    public CompletableFuture<Recovery.ResultadoTotal> recuperarTudo() {
        if (!recuperacaoTotal) return CompletableFuture.failedFuture(new IOException("Recuperacao total nao preparada"));
        return recovery.recuperarTudoAsync();
    }

    public void iniciar(BiPredicate<String, String> publicador) {
        executar(() -> {
            if (iniciouReplicacao) return;
            if (publicar == null) publicar = publicador;
            iniciouReplicacao = true;
            recuperacaoTotal = false;
            for (EscritaChunk escrita : List.copyOf(emCurso.values())) iniciarRonda(escrita);
            fila.scheduleWithFixedDelay(replicas::atualizarEstados, Wire.PERIODO_HB_MS,
                Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
            reconciler.iniciar();
        });
    }

    /** Pre-calcula os desafios antes de colocar o chunk na fila de replicacao. */
    public void submeter(ChunkSelado chunk) {
        Sealed sealed;
        try {
            sealed = Sealed.read(selados, chunk.id());
            desafios.preparar(sealed);
        } catch (IOException e) { throw new UncheckedIOException("Falha ao preparar posse na selagem", e); }
        executar(() -> {
            try {
                EntradaCatalogo entrada = catalogo.adicionar(chunk);
                if (catalogo.copiasNaoMortas(chunk.id(), replicas).size() >= catalogo.fatorReplicacao() || emCurso.containsKey(chunk.id()) || fila.isShutdown()) return;
                EscritaChunk escrita = new EscritaChunk(entrada, sealed, null);
                emCurso.put(chunk.id(), escrita);
                if (publicar != null) iniciarRonda(escrita);
            } catch (IOException e) { evento("ERRO", "Catalogo " + chunk.id() + ";" + e.getMessage()); }
        });
    }

    void receber(PubSubHub.Publicacao publicacao) {
        long rececaoMs = System.currentTimeMillis();
        executar(() -> {
            if (!publicacao.autorizada().getAsBoolean()) return;
            String id = publicacao.id();
            String texto = publicacao.mensagem();
            try {
                MensagemWire mensagem = Wire.decode(texto);
                mensagem.validarPublicacaoReplica(id);
                switch (mensagem.tipo()) {
                    case ACK -> { if (!recuperacaoTotal) confirmar(id, mensagem.campos()); }
                    case HB -> replicas.onHeartbeat(id, mensagem, rececaoMs);
                    case INVENTARIO -> {
                        if (recuperacaoTotal) { recovery.onInventarioTotal(id, mensagem); break; }
                        String lista = mensagem.campos().get(3);
                        reconciler.onInventario(id, lista.isEmpty() ? Set.of() : Set.of(lista.split(",", -1)));
                    }
                    case DATA -> pedidos.onData(id, mensagem);
                    case POSSE -> { if (!recuperacaoTotal) reconciler.onPosse(id, mensagem); }
                    case MANIFESTO -> { if (recuperacaoTotal) recovery.onManifesto(id, mensagem); }
                    default -> evento("ERRO", "Mensagem inesperada de " + id + " em tpf-lider");
                }
            } catch (IOException | IllegalArgumentException e) {
                if (texto.startsWith("ACK;") || texto.equals("ACK")) rejeitar("-", id, "formato-ou-identidade-invalida");
                else evento("ERRO", "Mensagem invalida de " + id + ";" + e.getMessage());
            }
        });
    }

    CompletableFuture<EstadoReplicacao> estado(PubSubHub hub) {
        return consultar(() -> {
            List<ReplicaRegistry.Replica> telemetria = replicas.snapshot();
            Set<String> reparacoes = new HashSet<>(reconciler.chunksEmReparacao());
            emCurso.values().stream().filter(e -> e.origem != null).forEach(e -> reparacoes.add(e.id()));
            synchronized (catalogo) {
                return new EstadoReplicacao(hub.idsRegistados(), telemetria, catalogo.snapshot(),
                    catalogo.fatorReplicacao(), catalogo.acksParaDuravel(), catalogo.versaoManifesto(), reparacoes.size());
            }
        });
    }
    public CompletableFuture<Integer> configurarR(int novoR) {
        return consultar(() -> {
            if (recuperacaoTotal) throw new IOException("Recuperacao total em curso");
            int anterior = catalogo.fatorReplicacao();
            Set<String> antesDuraveis = catalogo.snapshot().stream().filter(e -> e.estado() == Estado.DURAVEL)
                .map(e -> e.chunk().id()).collect(java.util.stream.Collectors.toSet());
            catalogo.configurarR(novoR);
            if (anterior != novoR) {
                evento("CONFIG_R", anterior + ";" + novoR);
                catalogo.snapshot().stream().filter(e -> e.estado() == Estado.DURAVEL
                    && !antesDuraveis.contains(e.chunk().id())).forEach(e -> evento("DURAVEL", e.chunk().id()));
                // O inventario inclui STORE ja recebidos cujo ACK ainda nao chegou.
                publicarMensagem(Wire.TOPICO_CTL, Wire.encode(MensagemWire.Tipo.INVENTARIO_PEDIDO,
                    java.util.UUID.randomUUID().toString()));
                reconciler.ronda();
            }
            return catalogo.fatorReplicacao();
        });
    }
    CompletableFuture<String> gerarToken(PubSubHub hub) { return consultar(hub::gerarToken); }
    CompletableFuture<Boolean> removerReplica(PubSubHub hub, String id) {
        return consultar(() -> {
            if (!hub.revogar(id)) return false;
            replicas.remover(id);
            for (EscritaChunk escrita : emCurso.values()) escrita.pendentes.remove(id);
            for (EntradaCatalogo entrada : catalogo.snapshot())
                if (entrada.replicas().contains(id)) catalogo.removerReplica(entrada.chunk().id(), id);
            return true;
        });
    }
    private <T> CompletableFuture<T> consultar(Callable<T> operacao) {
        CompletableFuture<T> resultado = new CompletableFuture<>();
        try {
            fila.execute(() -> {
                try { resultado.complete(operacao.call()); }
                catch (Exception e) { resultado.completeExceptionally(e); }
            });
        } catch (RejectedExecutionException e) { resultado.completeExceptionally(e); }
        return resultado;
    }

    private CompletableFuture<Boolean> reparar(EntradaCatalogo entrada, Sealed dados, String origem) {
        return consultar(() -> {
            EntradaCatalogo atual = catalogo.entrada(entrada.chunk().id());
            if (atual == null || emCurso.containsKey(atual.chunk().id())
                    || catalogo.copiasNaoMortas(atual.chunk().id(), replicas).size() >= catalogo.fatorReplicacao()) return false;
            EscritaChunk escrita = new EscritaChunk(atual, dados, origem);
            emCurso.put(escrita.id(), escrita);
            iniciarRonda(escrita);
            return true;
        });
    }

    private void iniciarRonda(EscritaChunk escrita) {
        if (fila.isShutdown() || emCurso.get(escrita.id()) != escrita) return;
        String id = escrita.id();
        escrita.entrada = catalogo.entrada(id);
        int faltam = catalogo.fatorReplicacao() - catalogo.copiasNaoMortas(id, replicas).size();
        if (faltam <= 0) { terminar(escrita); return; }
        escrita.ronda++;
        evento("RONDA", id + ";" + escrita.ronda);
        List<String> escolhidas = replicas.reserveAndChoose(id, escrita.entrada.chunk().tamanho(), faltam, escrita.tentadas);
        escrita.tentadas.addAll(escolhidas);
        if (!escolhidas.isEmpty()) {
            String store;
            try { store = mensagemStore(escrita); }
            catch (IOException | GeneralSecurityException e) {
                escolhidas.forEach(replica -> replicas.libertar(replica, id));
                terminar(escrita);
                evento("ERRO", "Leitura do chunk " + id + ";" + e.getMessage());
                subreplicado(escrita);
                return;
            }
            for (String replica : escolhidas) {
                // Registar antes de publicar torna tambem seguro um transporte de teste sincrono.
                escrita.pendentes.add(replica);
                if (publicarMensagem(Wire.topicReplica(replica), store)) {
                    evento("STORE", id + ";" + replica);
                    if (escrita.origem != null) evento("REPARACAO", id + ";" + escrita.origem + ";" + replica);
                } else {
                    escrita.pendentes.remove(replica);
                    replicas.libertar(replica, id);
                }
            }
        }
        if (escrita.pendentes.size() < faltam) subreplicado(escrita);
        escrita.prazo = fila.schedule(() -> expirar(escrita), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private boolean publicarMensagem(String topico, String mensagem) {
        BiPredicate<String, String> publicador = publicar;
        if (publicador == null) return false;
        try { return publicador.test(topico, mensagem); }
        catch (RuntimeException e) { evento("ERRO", "Falha de publicacao para " + topico + ";" + e.getClass().getSimpleName()); return false; }
    }

    private String mensagemStore(EscritaChunk escrita) throws IOException, GeneralSecurityException {
        Sealed s = escrita.dados;
        if (!s.id().equals(escrita.id()) || !ChunkCrypto.hash(s.ciphertext()).equals(s.id())
                || s.ciphertext().length != escrita.entrada.chunk().tamanho()) throw new IOException("Fonte de STORE invalida");
        Base64.Encoder b64 = Base64.getEncoder();
        return Wire.encode(MensagemWire.Tipo.STORE, s.id(), Integer.toString(s.keyVersion()),
            b64.encodeToString(s.salt()), b64.encodeToString(s.nonce()), Integer.toString(s.ciphertext().length),
            b64.encodeToString(s.ciphertext()));
    }

    private void confirmar(String idAutenticado, List<String> campos) {
        String replica = campos.get(0), chunk = campos.get(1);
        if (!chunk.matches("[0-9a-f]{64}") || !chunk.equals(campos.get(2))) {
            rejeitar(chunk.matches("[0-9a-f]{64}") ? chunk : "-", idAutenticado, "hash-invalido"); return;
        }
        if (!replica.equals(idAutenticado)) { rejeitar(chunk, idAutenticado, "identidade-incompativel"); return; }
        EscritaChunk escrita = emCurso.get(chunk);
        if (escrita == null || !escrita.pendentes.contains(replica)) { rejeitar(chunk, idAutenticado, "sem-STORE-pendente"); return; }
        EntradaCatalogo atual = catalogo.entrada(chunk);
        Estado anterior = atual.estado();
        try { escrita.entrada = catalogo.confirmar(chunk, replica); }
        catch (IOException e) { evento("ERRO", "Confirmacao de " + chunk + ";" + replica + ";" + e.getMessage()); return; }
        replicas.confirmarReserva(replica, chunk);
        escrita.pendentes.remove(replica);
        evento("ACK", chunk + ";" + replica);
        if (anterior == Estado.SELADO && escrita.entrada.estado() == Estado.DURAVEL) evento("DURAVEL", chunk);
        if (catalogo.copiasNaoMortas(chunk, replicas).size() >= catalogo.fatorReplicacao()
                && escrita.pendentes.isEmpty()) terminar(escrita);
    }
    private void rejeitar(String chunk, String id, String motivo) { evento("ACK-REJEITADO", chunk + ";" + id + ";" + motivo); }
    private void expirar(EscritaChunk escrita) {
        if (emCurso.get(escrita.id()) != escrita) return;
        libertarPendentes(escrita);
        if (escrita.ronda < Wire.MAX_RONDAS) iniciarRonda(escrita);
        else { subreplicado(escrita); emCurso.remove(escrita.id()); }
    }
    private void terminar(EscritaChunk escrita) {
        if (escrita.prazo != null) escrita.prazo.cancel(false);
        libertarPendentes(escrita); emCurso.remove(escrita.id());
    }
    private void libertarPendentes(EscritaChunk escrita) {
        escrita.pendentes.forEach(id -> replicas.libertar(id, escrita.id())); escrita.pendentes.clear();
    }
    private void subreplicado(EscritaChunk escrita) {
        evento("SUBREPLICADO", escrita.id() + ";" + catalogo.copiasNaoMortas(escrita.id(), replicas).size() + ";" + catalogo.fatorReplicacao());
    }
    private void evento(String tipo, String detalhe) {
        try { EventosLider.registar(eventos, tipo, detalhe); }
        catch (IOException e) { System.err.println("ERRO ao escrever " + tipo + ";" + detalhe + ";" + e.getMessage()); }
    }
    private void executar(Runnable tarefa) {
        try { fila.execute(tarefa); }
        catch (RejectedExecutionException e) { if (!fila.isShutdown()) throw e; }
    }

    @Override public void close() throws IOException {
        IOException falha = null;
        try { reconciler.close(); } catch (IOException e) { falha = e; }
        try { recovery.close(); }
        catch (IOException e) { if (falha == null) falha = e; else falha.addSuppressed(e); }
        pedidos.close(); fila.shutdown();
        try {
            if (!fila.awaitTermination(30, TimeUnit.SECONDS)) throw new IOException("Fila de replicacao ainda ativa");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); throw new IOException("Fecho da replicacao interrompido", e);
        } finally { emCurso.values().forEach(this::libertarPendentes); emCurso.clear(); }
        if (falha != null) throw falha;
    }
}

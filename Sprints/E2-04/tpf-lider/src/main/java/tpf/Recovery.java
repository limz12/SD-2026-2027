package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.HashSet;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiPredicate;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

/** Recuperacao parcial: le exclusivamente DATA das replicas, nunca os ficheiros locais de dados. */
public final class Recovery implements AutoCloseable {
    public record Intervalo(long de, long ate) {
        public Intervalo {
            if (de < 1 || ate < de) throw new IllegalArgumentException("Intervalo de LSN invalido");
        }
        @Override public String toString() { return de == ate ? Long.toString(de) : de + ".." + ate; }
    }
    public record FalhaIntegridade(String chunkId, String replica, String motivo) { }
    public record Resultado(List<Registo> registos, Map<String, String> replicasPorChunk,
                            List<FalhaIntegridade> falhasIntegridade) {
        public Resultado {
            registos = List.copyOf(registos);
            replicasPorChunk = Collections.unmodifiableMap(new LinkedHashMap<>(replicasPorChunk));
            falhasIntegridade = List.copyOf(falhasIntegridade);
        }
    }
    public static final class RecuperacaoIncompletaException extends IOException {
        private final List<Intervalo> emFalta;
        private final Resultado parcial;
        RecuperacaoIncompletaException(List<Intervalo> emFalta, Resultado parcial) {
            super("LSN em falta: " + String.join(", ", emFalta.stream().map(Intervalo::toString).toList()));
            this.emFalta = List.copyOf(emFalta); this.parcial = parcial;
        }
        public List<Intervalo> emFalta() { return emFalta; }
        public Resultado parcial() { return parcial; }
    }
    private record ChunkRecuperado(List<Registo> registos, String replica, Sealed dados) { }

    private final Catalog catalogo;
    private final ReplicaRegistry registry;
    private final PedidosChunk pedidos;
    private final ChunkCrypto crypto;
    private final BiConsumer<String, String> eventos;
    private final ExecutorService executor = Executors.newSingleThreadExecutor(
        tarefa -> new Thread(tarefa, "tpf-recuperacao"));
    private final Set<CompletableFuture<?>> operacoes = ConcurrentHashMap.newKeySet();
    private volatile boolean fechado;

    public Recovery(Catalog catalogo, ReplicaRegistry registry, PedidosChunk pedidos,
                    ChunkCrypto crypto, BiConsumer<String, String> eventos) {
        this.catalogo = catalogo; this.registry = registry; this.pedidos = pedidos;
        this.crypto = crypto; this.eventos = eventos;
    }

    /** Variante sincrona: chamar fora das threads que entregam DATA. */
    public List<Registo> recuperar(long lsnDe, long lsnAte) throws IOException, InterruptedException {
        return recuperarDetalhado(lsnDe, lsnAte).registos();
    }

    public Resultado recuperarDetalhado(long lsnDe, long lsnAte) throws IOException, InterruptedException {
        new Intervalo(lsnDe, lsnAte);
        if (fechado) throw new IOException("Recuperacao encerrada");
        if (contextoTotal != null && faseTotal != FaseTotal.CONCLUIDA)
            throw new IOException("Recuperacao total ainda nao concluida" );
        List<EntradaCatalogo> chunks = catalogo.chunksEntre(lsnDe, lsnAte);
        Map<Long, Registo> encontrados = new TreeMap<>();
        Map<String, String> usadas = new LinkedHashMap<>();
        List<FalhaIntegridade> falhas = new ArrayList<>();
        for (EntradaCatalogo entrada : chunks) {
            if (Thread.currentThread().isInterrupted()) throw new InterruptedException("Recuperacao interrompida");
            ChunkRecuperado chunk = pedirChunk(entrada, falhas);
            if (chunk == null) {
                eventos.accept("ERRO", entrada.chunk().id() + ";recuperacao;sem-copia-valida");
                continue;
            }
            usadas.put(entrada.chunk().id(), chunk.replica());
            for (Registo registo : chunk.registos()) {
                if (registo.getLsn() >= lsnDe && registo.getLsn() <= lsnAte)
                    encontrados.put(registo.getLsn(), registo);
            }
        }
        Resultado resultado = new Resultado(new ArrayList<>(encontrados.values()), usadas, falhas);
        List<Intervalo> emFalta = lacunas(lsnDe, lsnAte, resultado.registos());
        if (!emFalta.isEmpty()) {
            RecuperacaoIncompletaException erro = new RecuperacaoIncompletaException(emFalta, resultado);
            eventos.accept("ERRO", "Recuperacao parcial incompleta;" + erro.getMessage());
            throw erro;
        }
        return resultado;
    }

    public CompletableFuture<Resultado> recuperarAsync(long lsnDe, long lsnAte) {
        try { new Intervalo(lsnDe, lsnAte); }
        catch (IllegalArgumentException e) { return CompletableFuture.failedFuture(e); }
        return assinc(() -> recuperarDetalhado(lsnDe, lsnAte));
    }

    private <T> CompletableFuture<T> assinc(Callable<T> acao) {
        if (fechado) return CompletableFuture.failedFuture(new IOException("Recuperacao encerrada"));
        CompletableFuture<T> resultado = new CompletableFuture<>();
        operacoes.add(resultado);
        resultado.whenComplete((valor, erro) -> operacoes.remove(resultado));
        if (fechado) resultado.completeExceptionally(new IOException("Recuperacao encerrada"));
        try {
            if (!resultado.isDone()) executor.execute(() -> {
                if (resultado.isDone()) return;
                try { resultado.complete(acao.call()); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); resultado.completeExceptionally(e); }
                catch (Exception e) { resultado.completeExceptionally(e); }
            });
        } catch (RejectedExecutionException e) { resultado.completeExceptionally(e); }
        return resultado;
    }
    private ChunkRecuperado pedirChunk(EntradaCatalogo entrada, List<FalhaIntegridade> falhas)
            throws IOException, InterruptedException {
        if (fechado) throw new IOException("Recuperacao encerrada");
        String chunkId = entrada.chunk().id();
        List<String> candidatas = registry.snapshot().stream()
            .filter(r -> r.estado() != HeartbeatMonitor.Estado.MORTA && entrada.replicas().contains(r.id()))
            .sorted(Comparator.comparingLong(ReplicaRegistry.Replica::tempoRespostaMs)
                .thenComparing(ReplicaRegistry.Replica::id))
            .map(ReplicaRegistry.Replica::id).toList();
        for (String replica : candidatas) {
            // Um timeout anterior pode ter coincidido com a passagem de outra copia a MORTA.
            if (registry.snapshot().stream().noneMatch(r -> r.id().equals(replica)
                    && r.estado() != HeartbeatMonitor.Estado.MORTA)) continue;
            CompletableFuture<PedidosChunk.Recebido> pedido = pedidos.pedir(replica, chunkId);
            PedidosChunk.Recebido recebido;
            try {
                recebido = pedido.get();
            } catch (InterruptedException e) {
                pedido.cancel(false); Thread.currentThread().interrupt(); throw e;
            } catch (ExecutionException e) {
                if (e.getCause() instanceof PedidosChunk.IntegridadeException) {
                    falhas.add(new FalhaIntegridade(chunkId, replica, "hash"));
                    invalidarCopia(chunkId, replica);
                }
                // O broker ja registou INTEGRIDADE para um hash incorreto.
                // Falhas de transporte e timeouts nao sao falhas de integridade.
                continue;
            }
            try {
                if (recebido.chunk().ciphertext().length != entrada.chunk().tamanho())
                    throw new IOException("Tamanho difere do catalogo");
                // open verifica SHA-256 antes de derivar a chave e autenticar/decifrar GCM.
                byte[] texto = crypto.open(recebido.chunk());
                List<Registo> registos = Chunk.abrir(texto);
                validarRegistos(entrada.chunk(), registos);
                return new ChunkRecuperado(registos, replica, recebido.chunk());
            } catch (GeneralSecurityException e) {
                registarIntegridade(falhas, chunkId, replica, "autenticacao");
            } catch (IOException | IllegalArgumentException e) {
                registarIntegridade(falhas, chunkId, replica, "conteudo");
            }
        }
        return null;
    }

    private void registarIntegridade(List<FalhaIntegridade> falhas, String chunkId, String replica, String motivo) {
        falhas.add(new FalhaIntegridade(chunkId, replica, motivo));
        eventos.accept("INTEGRIDADE", chunkId + ";" + replica);
        if (motivo.equals("autenticacao")) invalidarCopia(chunkId, replica);
    }

    private void invalidarCopia(String chunkId, String replica) {
        try { catalogo.removerReplica(chunkId, replica); }
        catch (IOException e) { eventos.accept("ERRO", "Retirar copia corrompida;" + chunkId + ";" + replica + ";" + e.getMessage()); }
    }

    private static void validarRegistos(ChunkSelado esperado, List<Registo> registos) throws IOException {
        long quantidade = esperado.lsnAte() - esperado.lsnDe() + 1;
        if (registos.size() != quantidade) throw new IOException("Quantidade de registos difere do catalogo");
        for (int i = 0; i < registos.size(); i++) {
            if (registos.get(i).getLsn() != esperado.lsnDe() + i)
                throw new IOException("Sequencia de LSN difere do catalogo");
        }
    }

    private static List<Intervalo> lacunas(long de, long ate, List<Registo> registos) {
        List<Intervalo> resultado = new ArrayList<>();
        long seguinte = de;
        boolean terminou = false;
        for (Registo registo : registos) {
            long lsn = registo.getLsn();
            if (lsn > seguinte) resultado.add(new Intervalo(seguinte, lsn - 1));
            if (lsn == ate) { terminou = true; break; }
            seguinte = lsn + 1;
        }
        if (!terminou && seguinte <= ate) resultado.add(new Intervalo(seguinte, ate));
        return List.copyOf(resultado);
    }

    public record ResultadoTotal(long versaoManifesto, Resultado recuperado, List<Intervalo> perdidosNaoDuraveis) {
        public ResultadoTotal { perdidosNaoDuraveis = List.copyOf(perdidosNaoDuraveis); }
        public long ultimoLsn() {
            List<Registo> registos = recuperado.registos();
            return registos.isEmpty() ? 0 : registos.get(registos.size() - 1).getLsn();
        }
    }
    @FunctionalInterface interface AplicarInventario { void aplicar(String replica, Set<String> chunks) throws IOException; }
    record ConfiguracaoTotal(Path dados, Set<String> replicas, BiPredicate<String, String> publicar,
                             DesafiosPosse desafios, AplicarInventario inventarios,
                             long esperaManifestoMs, long esperaInventarioMs) {
        ConfiguracaoTotal {
            replicas = Set.copyOf(replicas);
            if (esperaManifestoMs <= 0 || esperaInventarioMs <= 0) throw new IllegalArgumentException("Prazos invalidos");
        }
    }
    private enum FaseTotal { PREPARADA, MANIFESTOS, SELECAO, INVENTARIOS, CHUNKS, CONCLUIDA, FALHOU }
    private record ManifestoRecebido(String replica, MensagemWire mensagem) { }
    private final Object monitorTotal = new Object();
    private final List<ManifestoRecebido> manifestos = new ArrayList<>();
    private final Map<String, Set<String>> inventarios = new LinkedHashMap<>();
    private final Set<String> consultasManifesto = new HashSet<>(), consultasInventario = new HashSet<>();
    private final AtomicBoolean iniciouTotal = new AtomicBoolean();
    private volatile ConfiguracaoTotal contextoTotal;
    private volatile FaseTotal faseTotal;
    private String pedidoManifesto, pedidoInventario;

    void prepararRecuperacaoTotal(ConfiguracaoTotal contexto) {
        synchronized (monitorTotal) {
            if (contextoTotal != null) throw new IllegalStateException("Recuperacao total ja preparada");
            contextoTotal = contexto;
            faseTotal = FaseTotal.PREPARADA;
        }
    }

    /** As respostas chegam apenas depois da validacao da identidade no hub. */
    public void onManifesto(String replica, MensagemWire mensagem) {
        synchronized (monitorTotal) {
            if (contextoTotal == null || !contextoTotal.replicas().contains(replica)
                    || mensagem.tipo() != MensagemWire.Tipo.MANIFESTO
                    || (faseTotal != FaseTotal.PREPARADA && faseTotal != FaseTotal.MANIFESTOS)) return;
            manifestos.add(new ManifestoRecebido(replica, mensagem));
        }
    }

    public void onInventarioTotal(String replica, MensagemWire mensagem) throws IOException {
        synchronized (monitorTotal) {
            if (contextoTotal == null || !contextoTotal.replicas().contains(replica)
                    || mensagem.tipo() != MensagemWire.Tipo.INVENTARIO
                    || !mensagem.campos().get(0).equals(replica)) return;
            registry.onInventario(replica);
            String lista = mensagem.campos().get(3);
            Set<String> chunks = lista.isEmpty() ? Set.of() : Set.of(lista.split(",", -1));
            inventarios.put(replica, chunks);
            if (faseTotal == FaseTotal.CHUNKS || faseTotal == FaseTotal.CONCLUIDA)
                contextoTotal.inventarios().aplicar(replica, chunks);
            // Quem se autenticar depois da difusao inicial tambem precisa de receber o pedido.
            if (faseTotal == FaseTotal.MANIFESTOS && consultasManifesto.add(replica))
                contextoTotal.publicar().test(Wire.TOPICO_CTL, Wire.encode(MensagemWire.Tipo.MANIFESTO_PEDIDO, pedidoManifesto));
            if (faseTotal == FaseTotal.INVENTARIOS && consultasInventario.add(replica))
                contextoTotal.publicar().test(Wire.TOPICO_CTL, Wire.encode(MensagemWire.Tipo.INVENTARIO_PEDIDO, pedidoInventario));
        }
    }

    public CompletableFuture<ResultadoTotal> recuperarTudoAsync() { return assinc(this::recuperarTudo); }

    public ResultadoTotal recuperarTudo() throws IOException, InterruptedException {
        ConfiguracaoTotal contexto = contextoTotal;
        if (contexto == null) throw new IOException("Recuperacao total nao preparada");
        if (!iniciouTotal.compareAndSet(false, true)) throw new IOException("Recuperacao total ja iniciada");
        Path pendente = contexto.dados().resolve("recuperacao-total.pending");
        try {
            if (contexto.replicas().isEmpty()) throw new IOException("Sem replicas registadas para recuperar");
            Files.writeString(pendente, "recuperacao-total-v1\n", StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.SYNC);
            synchronized (monitorTotal) {
                faseTotal = FaseTotal.MANIFESTOS;
                pedidoManifesto = UUID.randomUUID().toString();
            }
            contexto.publicar().test(Wire.TOPICO_CTL, Wire.encode(MensagemWire.Tipo.MANIFESTO_PEDIDO, pedidoManifesto));
            esperar(contexto.esperaManifestoMs());
            List<ManifestoRecebido> respostas;
            synchronized (monitorTotal) { faseTotal = FaseTotal.SELECAO; respostas = List.copyOf(manifestos); }
            byte[] escolhido = null;
            long maior = -1;
            List<ManifestoRecebido> validos = new ArrayList<>();
            for (ManifestoRecebido resposta : respostas) {
                byte[] aberto;
                try { aberto = Catalog.abrirManifesto(resposta.mensagem(), crypto); }
                catch (GeneralSecurityException | IOException e) {
                    eventos.accept("INTEGRIDADE", resposta.mensagem().campos().get(1) + ";" + resposta.replica());
                    continue;
                }
                validos.add(resposta);
                long versao = Long.parseLong(resposta.mensagem().campos().get(0));
                if (versao > maior) { maior = versao; escolhido = aberto; }
                else if (versao == maior && !Arrays.equals(escolhido, aberto))
                    throw new IOException("Manifestos autenticos divergentes com a mesma versao");
            }
            for (ManifestoRecebido resposta : validos)
                if (Long.parseLong(resposta.mensagem().campos().get(0)) < maior)
                    eventos.accept("MANIFESTO-IGNORADO", resposta.mensagem().campos().get(0) + ";" + resposta.replica());            if (escolhido == null) throw new IOException("Nenhum manifesto autentico recebido");
            catalogo.deManifesto(escolhido);
            Set<String> duraveis = catalogo.snapshot().stream()
                .filter(e -> e.estado() == EntradaCatalogo.Estado.DURAVEL).map(e -> e.chunk().id())
                .collect(java.util.stream.Collectors.toSet());
            synchronized (monitorTotal) {
                faseTotal = FaseTotal.INVENTARIOS;
                pedidoInventario = UUID.randomUUID().toString();
            }
            contexto.publicar().test(Wire.TOPICO_CTL, Wire.encode(MensagemWire.Tipo.INVENTARIO_PEDIDO, pedidoInventario));
            esperar(contexto.esperaInventarioMs());
            synchronized (monitorTotal) {
                for (var inventario : inventarios.entrySet()) contexto.inventarios().aplicar(inventario.getKey(), inventario.getValue());
                faseTotal = FaseTotal.CHUNKS;
            }
            TreeMap<Long, Registo> encontrados = new TreeMap<>();
            Map<String, String> usadas = new LinkedHashMap<>();
            List<FalhaIntegridade> falhas = new ArrayList<>();
            List<Intervalo> perdas = new ArrayList<>(), obrigatoriosEmFalta = new ArrayList<>();
            for (EntradaCatalogo entrada : catalogo.snapshot()) {
                ChunkRecuperado chunk = pedirChunk(entrada, falhas);
                if (chunk == null) {
                    eventos.accept("ERRO", entrada.chunk().id() + ";recuperacao-total;sem-copia-valida");
                    Intervalo intervalo = new Intervalo(entrada.chunk().lsnDe(), entrada.chunk().lsnAte());
                    if (duraveis.contains(entrada.chunk().id())) obrigatoriosEmFalta.add(intervalo);
                    else { perdas.add(intervalo); catalogo.removerChunk(entrada.chunk().id()); }
                    continue;
                }
                usadas.put(entrada.chunk().id(), chunk.replica());
                chunk.registos().forEach(r -> encontrados.put(r.getLsn(), r));
                contexto.desafios().preparar(chunk.dados());
            }
            Resultado resultado = new Resultado(new ArrayList<>(encontrados.values()), usadas, falhas);
            long ultimo = encontrados.isEmpty() ? 0 : encontrados.lastKey();
            if (ultimo > 0) obrigatoriosEmFalta.addAll(lacunas(1, ultimo, resultado.registos()));
            if (!obrigatoriosEmFalta.isEmpty()) throw new RecuperacaoIncompletaException(unir(obrigatoriosEmFalta), resultado);
            if (ultimo == Long.MAX_VALUE) throw new IOException("Nao existe LSN seguinte disponivel");
            gravarLogAtomico(contexto.dados().resolve("registos.log"), resultado.registos());
            catalogo.gravarAtomico();
            EventosLider.registar(contexto.dados().resolve("eventos-lider.txt"), "RECUPERADO",
                (ultimo == 0 ? 0 : 1) + ";" + ultimo + ";" + resultado.registos().size());
            Files.delete(pendente);
            synchronized (monitorTotal) { faseTotal = FaseTotal.CONCLUIDA; }
            return new ResultadoTotal(maior, resultado, perdas);
        } catch (IOException | InterruptedException | RuntimeException e) {
            synchronized (monitorTotal) { faseTotal = FaseTotal.FALHOU; }
            eventos.accept("ERRO", "Recuperacao total falhou;" + e.getMessage());
            throw e;
        }
    }

    private static void esperar(long ms) throws InterruptedException, IOException {
        CompletableFuture<Void> espera = new CompletableFuture<>();
        try { espera.completeOnTimeout(null, ms, TimeUnit.MILLISECONDS).get(); }
        catch (ExecutionException e) { throw new IOException("Falha na recolha de respostas", e.getCause()); }
        catch (InterruptedException e) { espera.cancel(false); Thread.currentThread().interrupt(); throw e; }
    }

    private static List<Intervalo> unir(List<Intervalo> intervalos) {
        List<Intervalo> resultado = new ArrayList<>();
        for (Intervalo i : intervalos.stream().sorted(Comparator.comparingLong(Intervalo::de)).toList()) {
            if (resultado.isEmpty()) resultado.add(i);
            else {
                Intervalo anterior = resultado.get(resultado.size() - 1);
                if (anterior.ate() == Long.MAX_VALUE || i.de() <= anterior.ate() + 1)
                    resultado.set(resultado.size() - 1, new Intervalo(anterior.de(), Math.max(anterior.ate(), i.ate())));
                else resultado.add(i);
            }
        }
        return List.copyOf(resultado);
    }

    private static void gravarLogAtomico(Path destino, List<Registo> registos) throws IOException {
        StringBuilder texto = new StringBuilder();
        registos.forEach(r -> texto.append(r.toLine()).append('\n'));
        Path tmp = Files.createTempFile(destino.getParent(), "registos-recuperados-", ".tmp");
        try {
            Files.writeString(tmp, texto, StandardCharsets.UTF_8, StandardOpenOption.WRITE, StandardOpenOption.SYNC);
            Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            try { Files.deleteIfExists(tmp); } catch (IOException extra) { e.addSuppressed(extra); }
            throw e;
        }
    }
    @Override public void close() throws IOException {
        fechado = true;
        operacoes.forEach(f -> f.completeExceptionally(new IOException("Recuperacao encerrada")));
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) throw new IOException("Recuperacao ainda ativa");
        } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException("Fecho da recuperacao interrompido", e); }
    }
}

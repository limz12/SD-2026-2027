package tpf;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ProtocolException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.Signature;
import java.time.Duration;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import tpf.MensagemWire.Tipo;

/** Serviço de uma réplica, num processo separado do líder. */
public final class ReplicaService {
    private static final Duration PRAZO_LIGACAO = Duration.ofSeconds(10);
    private static final int FECHO_POLITICA = 1008;

    private final String id;
    private final URI url;
    private final long quota;
    private final Path eventos;
    private final IdentidadeReplica identidade;
    private final ArmazemReplica armazem;
    // O armazenamento, os ACK e os HB correm na mesma fila e mantêm a ordem de envio.
    private final ScheduledExecutorService tarefas = Executors.newSingleThreadScheduledExecutor();

    ReplicaService(String id, URI url, long quota, Path pasta)
            throws IOException, GeneralSecurityException {
        this.id = id;
        this.url = url;
        this.quota = quota;
        eventos = pasta.resolveSibling("eventos-" + id + ".txt");
        identidade = IdentidadeReplica.abrir(pasta);
        armazem = new ArmazemReplica(pasta, quota);
    }

    public static void main(String[] args) {
        if (args.length < 3 || args.length > 4) {
            System.err.println("Uso: ReplicaService <id> <url> <quotaBytes> [token]");
            System.exit(1);
        }

        try {
            Wire.validarNomesPropriedades();
            if (Wire.BACKOFF_MIN_MS > Wire.BACKOFF_MAX_MS) {
                throw new IllegalArgumentException("tpf.backoffMin deve ser menor ou igual a tpf.backoffMax");
            }
            String id = args[0];
            validarId(id);
            URI url = lerUrl(args[1]);
            long quota = Long.parseLong(args[2]);
            if (quota < 0) throw new IllegalArgumentException("quotaBytes deve ser não negativa");
            String token = args.length == 4 ? args[3] : null;
            if (token != null && (token.isBlank() || token.indexOf(';') >= 0
                    || token.codePoints().anyMatch(Character::isISOControl))) {
                throw new IllegalArgumentException("Formato de token inválido");
            }

            Path pasta = Files.createDirectories(Path.of("dados-" + id).toAbsolutePath());
            if (!Files.isDirectory(pasta, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("A pasta de dados não é uma pasta regular");
            }
            try (FileChannel canal = FileChannel.open(pasta.resolve(".replica.lock"),
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
                 FileLock bloqueio = canal.tryLock()) {
                if (bloqueio == null) throw new IOException("A pasta de dados já está em uso");
                HttpClient cliente = HttpClient.newHttpClient();
                new ReplicaService(id, url, quota, pasta).executar(token, cliente::newWebSocketBuilder);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExceptionInInitializerError e) {
            System.err.println("ERRO na configuração da réplica: " + e.getCause().getMessage());
            System.exit(1);
        } catch (IOException | UncheckedIOException | GeneralSecurityException | IllegalArgumentException e) {
            System.err.println("ERRO no arranque da réplica: " + e.getMessage());
            System.exit(1);
        }
    }

    private static URI lerUrl(String texto) {
        URI url;
        try {
            url = URI.create(texto);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("URL WebSocket inválida");
        }
        if ((!"ws".equalsIgnoreCase(url.getScheme()) && !"wss".equalsIgnoreCase(url.getScheme()))
                || url.getHost() == null || url.getUserInfo() != null || url.getFragment() != null) {
            throw new IllegalArgumentException("A URL da réplica deve indicar um servidor ws:// ou wss://");
        }
        return url;
    }

    private static void validarId(String id) {
        if (id.isBlank() || id.endsWith(".") || id.endsWith(" ")
                || id.codePoints().anyMatch(c -> Character.isISOControl(c) || "/\\:;,*?\"<>|".indexOf(c) >= 0)) {
            throw new IllegalArgumentException("ID de réplica inválido para o protocolo ou para o nome da pasta");
        }
    }

    void executar(String token, Supplier<WebSocket.Builder> ligacoes) throws InterruptedException {
        long espera = Wire.BACKOFF_MIN_MS;
        // A existência da chave local não prova que o hub concluiu o registo.
        boolean comToken = token != null;
        try {
            while (!Thread.currentThread().isInterrupted()) {
                Sessao sessao = new Sessao(comToken ? token : null);
                boolean pronta = false;
                try {
                    ligacoes.get().connectTimeout(PRAZO_LIGACAO).buildAsync(url, sessao).get();
                    sessao.pronta.get(PRAZO_LIGACAO.toMillis(), TimeUnit.MILLISECONDS);
                    pronta = true;
                    sessao.terminada.get();
                    if (sessao.codigoFecho != 1000 && sessao.codigoFecho != 1001) {
                        registar("ERRO", "WebSocket terminou com código " + sessao.codigoFecho);
                    }
                } catch (ExecutionException e) {
                    Throwable causa = e.getCause() == null ? e : e.getCause();
                    String detalhe = causa.getMessage();
                    if (detalhe != null) detalhe = detalhe.replace('\r', ' ').replace('\n', ' ');
                    registar("ERRO", "Ligação WebSocket: " + causa.getClass().getSimpleName()
                            + (detalhe == null || detalhe.isBlank() ? "" : " - " + detalhe));
                } catch (TimeoutException e) {
                    registar("ERRO", "Tempo de autenticação WebSocket esgotado");
                } finally {
                    sessao.cancelar();
                }
                if (sessao.ligacao != null) registar("DESLIGADO", "id=" + id);
                if (pronta && sessao.codigoFecho != FECHO_POLITICA) espera = Wire.BACKOFF_MIN_MS;

                // Se a confirmação se perdeu, o registo pode ter sido persistido.
                // Tenta OLA;<id>; se o hub ainda não o conhecer, reutiliza o token.
                if (sessao.confirmada) {
                    token = null;
                    comToken = false;
                } else if (comToken) {
                    comToken = !sessao.olaEnviado;
                } else {
                    comToken = token != null && sessao.codigoFecho == FECHO_POLITICA && !sessao.desafiada;
                }

                registar("RELIGAR", Long.toString(espera));
                Thread.sleep(espera);
                espera += Math.min(espera, Wire.BACKOFF_MAX_MS - espera);
            }
        } finally {
            tarefas.shutdownNow();
        }
    }

    @FunctionalInterface
    private interface TarefaLigacao {
        void executar() throws Exception;
    }

    private final class Sessao implements WebSocket.Listener {
        private final String token;
        private final CompletableFuture<Void> pronta = new CompletableFuture<>();
        private final CompletableFuture<Void> terminada = new CompletableFuture<>();
        private final StringBuilder fragmentos = new StringBuilder();
        private volatile WebSocket ligacao;
        private volatile boolean olaEnviado;
        private volatile boolean desafiada;
        private volatile boolean confirmada;
        private volatile int codigoFecho;
        private ScheduledFuture<?> heartbeat;

        private Sessao(String token) {
            this.token = token;
        }

        @Override
        public void onOpen(WebSocket socket) {
            ligacao = socket;
            agendar(socket, () -> {
                if (token == null) {
                    enviar(socket, Tipo.OLA, id);
                } else {
                    String publica = Base64.getEncoder().encodeToString(identidade.chaves().getPublic().getEncoded());
                    enviar(socket, Tipo.OLA, id, publica, token);
                }
                olaEnviado = true;
                socket.request(1);
            });
        }

        @Override
        public CompletionStage<?> onText(WebSocket socket, CharSequence texto, boolean ultimo) {
            fragmentos.append(texto);
            if (!ultimo) {
                socket.request(1);
                return null;
            }
            String mensagem = fragmentos.toString();
            fragmentos.setLength(0);
            return agendar(socket, () -> {
                receber(socket, mensagem);
                if (!terminada.isDone()) socket.request(1);
            });
        }

        @Override
        public CompletionStage<?> onBinary(WebSocket socket, ByteBuffer bytes, boolean ultimo) {
            falhar(socket, new ProtocolException("O protocolo utiliza tramas de texto"));
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket socket, int codigo, String motivo) {
            codigoFecho = codigo;
            pronta.completeExceptionally(new IOException("WebSocket fechado durante a autenticação (" + codigo + ")"));
            terminada.complete(null);
            return null;
        }

        @Override
        public void onError(WebSocket socket, Throwable erro) {
            falhar(socket, erro);
        }

        private CompletableFuture<Void> agendar(WebSocket socket, TarefaLigacao tarefa) {
            return CompletableFuture.runAsync(() -> processar(socket, tarefa), tarefas);
        }

        private void processar(WebSocket socket, TarefaLigacao tarefa) {
            if (terminada.isDone()) return;
            try {
                tarefa.executar();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                falhar(socket, e);
            } catch (Exception e) {
                falhar(socket, e);
            }
        }

        private void falhar(WebSocket socket, Throwable erro) {
            pronta.completeExceptionally(erro);
            terminada.completeExceptionally(erro);
            socket.abort();
        }

        private void cancelar() throws InterruptedException {
            terminada.complete(null);
            if (ligacao != null) ligacao.abort();
            try {
                tarefas.submit(() -> {
                    if (heartbeat != null) heartbeat.cancel(false);
                }).get();
            } catch (ExecutionException e) {
                throw new IllegalStateException("Falha ao cancelar heartbeat", e);
            }
        }

        private void receber(WebSocket socket, String texto) throws Exception {
            MensagemWire mensagem;
            try {
                mensagem = MensagemWire.decode(texto);
            } catch (IllegalArgumentException e) {
                if (!pronta.isDone()) throw new ProtocolException("Esperava confirmação do hub");
                registar("ERRO", "Mensagem inválida do hub");
                return;
            }

            if (!pronta.isDone()) {
                if (!desafiada) {
                    if (mensagem.tipo() != Tipo.DESAFIO) throw new ProtocolException("Esperava DESAFIO do hub");
                    autenticar(socket, mensagem.campos().get(0));
                } else {
                    if (mensagem.tipo() != Tipo.AUTENTICADO || !id.equals(mensagem.campos().get(0))) {
                        throw new ProtocolException("Esperava AUTENTICADO para esta réplica");
                    }
                    concluirAutenticacao(socket);
                }
            } else if (mensagem.tipo() == Tipo.STORE) {
                guardar(socket, mensagem.campos());
            } else if (mensagem.tipo() == Tipo.FETCH) {
                fetch(socket, mensagem.campos());
            } else if (mensagem.tipo() == Tipo.DELETE) {
                apagar(socket, mensagem.campos());
            } else if (mensagem.tipo() == Tipo.MANIFESTO) {
                receberManifesto(mensagem.campos());
            } else if (mensagem.tipo() == Tipo.MANIFESTO_Q) {
                responderManifesto(socket, mensagem.campos());
            } else if (mensagem.tipo() == Tipo.INVENTARIO_Q) {
                responderInventario(socket, mensagem.campos());
            } else if (mensagem.tipo() == Tipo.POSSE_Q) {
                responderPosse(socket, mensagem.campos());
            } else {
                registar("ERRO", "Mensagem inesperada do hub: " + mensagem.tipo());
            }
        }

        private void autenticar(WebSocket socket, String nonce) throws Exception {
            if (Base64.getDecoder().decode(nonce).length != 32) throw new ProtocolException("Nonce inválido");
            desafiada = true;
            Signature assinatura = Signature.getInstance("Ed25519");
            assinatura.initSign(identidade.chaves().getPrivate());
            assinatura.update(("tpf-registo|" + id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
            enviar(socket, Tipo.PROVA, id, Base64.getEncoder().encodeToString(assinatura.sign()));
        }

        private void concluirAutenticacao(WebSocket socket) throws Exception {
            // O hub só envia AUTENTICADO depois de validar a prova e, se novo,
            // publicar replicas.txt. A partir daqui OLA;<id> é seguro na religação.
            confirmada = true;
            enviar(socket, Tipo.SUB, Wire.topicReplica(id));
            enviar(socket, Tipo.SUB, Wire.TOPICO_CTL);
            publicar(socket, Tipo.INVENTARIO, id, "liga",
                    Integer.toString(armazem.inventario().size()), String.join(",", armazem.inventario()));
            enviarHeartbeat(socket);
            heartbeat = tarefas.scheduleWithFixedDelay(() -> processar(socket, () -> enviarHeartbeat(socket)),
                    Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
            if (pronta.complete(null)) registar("LIGADO", "id=" + id);
        }

        private void enviarHeartbeat(WebSocket socket) throws InterruptedException, ExecutionException, TimeoutException {
            publicar(socket, Tipo.HB, id, Long.toString(armazem.usados()), Long.toString(quota),
                    Integer.toString(armazem.versaoManifesto()));
        }

        private void fetch(WebSocket socket, List<String> campos)
                throws InterruptedException, ExecutionException, TimeoutException, IOException {
            String pedido = campos.get(0), chunkId = campos.get(1);
            try {
                byte[] bin = armazem.lerChunk(chunkId);
                byte[] hdr = armazem.lerCabecalho(chunkId);
                String[] cabecalho = new String(hdr, StandardCharsets.UTF_8).strip().split(";", -1);
                if (cabecalho.length != 3) throw new IOException("Cabeçalho inválido");
                publicar(socket, Tipo.DATA, id, pedido, chunkId, cabecalho[0],
                        cabecalho[1], cabecalho[2], Base64.getEncoder().encodeToString(bin));
            } catch (IOException e) {
                registar("ERRO", "FETCH sem dados " + chunkId);
            }
        }

        private void apagar(WebSocket socket, List<String> campos) throws IOException {
            String chunkId = campos.get(0);
            armazem.remover(chunkId);
            registar("REMOVIDO", chunkId);
        }

        private void receberManifesto(List<String> campos) throws IOException {
            int versao = Integer.parseInt(campos.get(0));
            byte[] dados = Base64.getDecoder().decode(campos.get(5));
            if (armazem.guardarManifesto(versao, campos.get(1), campos.get(2), campos.get(3),
                    campos.get(4), dados)) registar("MANIFESTO", Integer.toString(versao));
        }

        private void responderManifesto(WebSocket socket, List<String> campos)
                throws InterruptedException, ExecutionException, TimeoutException, IOException {
            byte[] dados = armazem.lerManifesto();
            if (dados == null) return;
            String cabecalho = armazem.lerCabecalhoManifesto();
            if (cabecalho == null) return;
            String[] h = cabecalho.split(";", -1);
            if (h.length != 4) throw new IOException("Cabeçalho de manifesto inválido");
            publicar(socket, Tipo.MANIFESTO, Integer.toString(armazem.versaoManifesto()),
                    h[0], h[1], h[2], h[3], Base64.getEncoder().encodeToString(dados));
        }

        private void responderInventario(WebSocket socket, List<String> campos)
                throws InterruptedException, ExecutionException, TimeoutException, IOException {
            String pedido = campos.get(0);
            publicar(socket, Tipo.INVENTARIO, id, pedido,
                    Integer.toString(armazem.inventario().size()),
                    String.join(",", armazem.inventario()));
        }

        private void responderPosse(WebSocket socket, List<String> campos)
                throws Exception {
            String pedido = campos.get(0), chunkId = campos.get(1);
            long inicio = Long.parseLong(campos.get(2));
            int comprimento = Integer.parseInt(campos.get(3));
            byte[] nonce = Base64.getDecoder().decode(campos.get(4));
            byte[] dados = armazem.lerChunk(chunkId);
            if (inicio < 0 || inicio > dados.length || comprimento < 0
                    || inicio + comprimento > dados.length) throw new ProtocolException("Intervalo POSSE inválido");
            byte[] entrada = new byte[nonce.length + comprimento];
            System.arraycopy(nonce, 0, entrada, 0, nonce.length);
            System.arraycopy(dados, (int) inicio, entrada, nonce.length, comprimento);
            String resposta = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(entrada));
            publicar(socket, Tipo.POSSE, id, pedido, resposta);
        }

        private void guardar(WebSocket socket, List<String> campos)
                throws InterruptedException, ExecutionException, TimeoutException {
            String chunkId = campos.get(0);
            ArmazemReplica.Resultado resultado;
            try {
                resultado = armazem.guardar(chunkId, campos.get(1), campos.get(2));
            } catch (IOException e) {
                registar("ERRO", "STORE recusado: " + e.getMessage());
                return;
            }
            if (resultado == ArmazemReplica.Resultado.QUOTA) {
                registar("QUOTA", chunkId + " usados=" + armazem.usados() + " quota=" + quota);
                return;
            }
            registar("STORE", chunkId + " " + resultado);
            publicar(socket, Tipo.ACK, id, chunkId, chunkId);
        }
    }

    private static void publicar(WebSocket socket, Tipo tipo, String... campos)
            throws InterruptedException, ExecutionException, TimeoutException {
        String mensagem = new MensagemWire(tipo, List.of(campos)).encode();
        enviar(socket, Tipo.PUB, Wire.TOPICO_LIDER, mensagem);
    }

    private static void enviar(WebSocket socket, Tipo tipo, String... campos)
            throws InterruptedException, ExecutionException, TimeoutException {
        String texto = new MensagemWire(tipo, List.of(campos)).encode();
        socket.sendText(texto, true).get(PRAZO_LIGACAO.toMillis(), TimeUnit.MILLISECONDS);
    }

    private synchronized void registar(String evento, String detalhe) {
        String linha = System.currentTimeMillis() + ";" + evento + ";"
                + detalhe.replace('\r', ' ').replace('\n', ' ') + "\n";
        try {
            Files.writeString(eventos, linha, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("ERRO ao escrever " + eventos.getFileName() + ": " + e.getMessage());
        }
    }
}

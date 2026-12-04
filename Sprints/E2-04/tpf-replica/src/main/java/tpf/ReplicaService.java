package tpf;

import java.security.MessageDigest;
import java.util.HexFormat;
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
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.security.Signature;
import java.time.Duration;
import java.util.Base64;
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
    private final Path pasta;
    private final Path eventos;
    private final IdentidadeReplica identidade;
    private final ArmazemReplica armazem;
    // O armazenamento, os ACK e os HB correm na mesma fila e mantêm a ordem de envio.
    private final ScheduledExecutorService tarefas = Executors.newSingleThreadScheduledExecutor();

    private final Path ficheiroManifesto;
    private int versaoManifestoGuardada = 0;

    ReplicaService(String id, URI url, long quota, Path pasta)
            throws IOException, GeneralSecurityException {
        this.id = id;
        this.url = url;
        this.quota = quota;
        this.pasta = pasta;
        eventos = pasta.resolveSibling("eventos-" + id + ".txt");
        identidade = IdentidadeReplica.abrir(pasta);
        ficheiroManifesto = pasta.resolve("manifesto.bin");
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
                    registar("ERRO", "Ligação WebSocket: " + e.getCause().getClass().getSimpleName());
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

        private int versaoManifestoGuardada = 0;
        private final Path ficheiroManifesto = ReplicaService.this.ficheiroManifesto;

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
                tratarFetch(socket, mensagem.campos());
            } else if (mensagem.tipo() == Tipo.DELETE) {
                tratarDelete(socket, mensagem.campos());
            } else if (mensagem.tipo() == Tipo.MANIFESTO) {
                tratarManifesto(socket, mensagem.campos());
            } else if (mensagem.tipo() == Tipo.MANIFESTO_QUERY) {
                tratarManifestoQuery(socket, mensagem.campos());
            } else if (mensagem.tipo() == Tipo.INVENTARIO_QUERY) {
                tratarInventarioQuery(socket, mensagem.campos());
            } else if (mensagem.tipo() == Tipo.POSSE_QUERY) {
                tratarPosseQuery(socket, mensagem.campos());
            }else {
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
            publicar(socket, Tipo.INVENTARIO, id, String.join(",", armazem.inventario()));
            enviarHeartbeat(socket);
            heartbeat = tarefas.scheduleWithFixedDelay(() -> processar(socket, () -> enviarHeartbeat(socket)),
                    Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
            if (pronta.complete(null)) registar("LIGADO", "id=" + id);
        }

        private void enviarHeartbeat(WebSocket socket) throws InterruptedException, ExecutionException, TimeoutException {
            publicar(socket, Tipo.HB, id, Long.toString(armazem.usados()), Long.toString(quota),
                Integer.toString(versaoManifestoGuardada));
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

        private void tratarFetch(WebSocket socket, List<String> campos) throws Exception {
            String pedido = campos.get(0);
            String chunkId = campos.get(1);
            Path bin = pasta.resolve(chunkId + ".bin");
            Path hdr = pasta.resolve(chunkId + ".hdr");
            if (!Files.isRegularFile(bin, LinkOption.NOFOLLOW_LINKS)
                    || !Files.isRegularFile(hdr, LinkOption.NOFOLLOW_LINKS)) {
                return; // não responder se o chunk não existir
            }
            byte[] dados = Files.readAllBytes(bin);
            String[] hdrCampos = Files.readString(hdr, StandardCharsets.UTF_8).strip().split(";", -1);
            String versaoChave = hdrCampos[0];
            String salt = hdrCampos[1];
            String nonce = hdrCampos[2];
            publicar(socket, Tipo.DATA, id, pedido, chunkId, versaoChave, salt, nonce,
                    Base64.getEncoder().encodeToString(dados));
        }

        private void tratarDelete(WebSocket socket, List<String> campos) throws Exception {
            String chunkId = campos.get(0);
            Path bin = pasta.resolve(chunkId + ".bin");
            Path hdr = pasta.resolve(chunkId + ".hdr");
            boolean apagou = false;
            if (Files.isRegularFile(bin, LinkOption.NOFOLLOW_LINKS)) {
                long tamanho = Files.size(bin);
                Files.delete(bin);
                apagou = true;
            }
            if (Files.isRegularFile(hdr, LinkOption.NOFOLLOW_LINKS)) {
                Files.delete(hdr);
                apagou = true;
            }
            if (apagou) {
                registar("REMOVIDO", chunkId);
            }
        }

        private void tratarManifesto(WebSocket socket, List<String> campos) throws Exception {
            int versao = Integer.parseInt(campos.get(0));
            String chunkId = campos.get(1);
            String versaoChave = campos.get(2);
            String salt = campos.get(3);
            String nonce = campos.get(4);
            String dados = campos.get(5);
            if (versao <= versaoManifestoGuardada) {
                return; // ignorar versões antigas ou iguais
            }
            byte[] conteudo = new MensagemWire(Tipo.MANIFESTO,
                    List.of(Integer.toString(versao), chunkId, versaoChave, salt, nonce, dados)).encode()
                    .getBytes(StandardCharsets.UTF_8);
            Path temporario = Files.createTempFile(pasta, "manifesto-", ".tmp");
            try {
                Files.write(temporario, conteudo, StandardOpenOption.WRITE, StandardOpenOption.SYNC);
                Files.move(temporario, ficheiroManifesto, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
                versaoManifestoGuardada = versao;
                registar("MANIFESTO", "versao=" + versao + " chunkId=" + chunkId);
            } catch (IOException e) {
                try {
                    Files.deleteIfExists(temporario);
                } catch (IOException limpeza) {
                    e.addSuppressed(limpeza);
                }
                throw e;
            }
        }

        private void tratarManifestoQuery(WebSocket socket, List<String> campos) throws Exception {
            String pedido = campos.get(0);
            if (!Files.isRegularFile(ficheiroManifesto, LinkOption.NOFOLLOW_LINKS)) {
                return; // não tem manifesto para enviar
            }
            byte[] conteudo = Files.readAllBytes(ficheiroManifesto);
            String linha = new String(conteudo, StandardCharsets.UTF_8).strip();
            String[] partes = linha.split(";", -1);
            // formato armazenado: MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>
            if (partes.length >= 7 && "MANIFESTO".equals(partes[0])) {
                publicar(socket, Tipo.MANIFESTO, partes[1], partes[2], partes[3], partes[4], partes[5],
                        partes[6]);
            }
        }

        private void tratarInventarioQuery(WebSocket socket, List<String> campos) throws Exception {
            String pedido = campos.get(0);
            List<String> ids = armazem.inventario();
            publicar(socket, Tipo.INVENTARIO_RESP, id, pedido, Integer.toString(ids.size()),
                    String.join(",", ids));
        }

        private void tratarPosseQuery(WebSocket socket, List<String> campos) throws Exception {
            String pedido = campos.get(0);
            String chunkId = campos.get(1);
            long inicio = Long.parseLong(campos.get(2));
            long comprimento = Long.parseLong(campos.get(3));
            String nonce = campos.get(4);
            Path bin = pasta.resolve(chunkId + ".bin");
            if (!Files.isRegularFile(bin, LinkOption.NOFOLLOW_LINKS)) {
                return;
            }
            byte[] buffer = new byte[(int) comprimento];
            try (FileChannel canal = FileChannel.open(bin, StandardOpenOption.READ)) {
                int lidos = canal.read(ByteBuffer.wrap(buffer), inicio);
                if (lidos < 0) {
                    return;
                }
                byte[] bytes = java.util.Arrays.copyOf(buffer, lidos);
                // O protocolo especifica SHA-256(nonce || bytes) com bytes crus
                byte[] nonceBytes = Base64.getDecoder().decode(nonce);
                byte[] desafio = new byte[nonceBytes.length + lidos];
                System.arraycopy(nonceBytes, 0, desafio, 0, nonceBytes.length);
                System.arraycopy(bytes, 0, desafio, nonceBytes.length, lidos);
                String hash = sha256(desafio);
                publicar(socket, Tipo.POSSE_RESP, id, pedido, hash);
            }
        }

        private static String sha256(byte[] dados) {
            try {
                return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(dados));
            } catch (Exception e) {
                throw new IllegalStateException("SHA-256 indisponível", e);
            }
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

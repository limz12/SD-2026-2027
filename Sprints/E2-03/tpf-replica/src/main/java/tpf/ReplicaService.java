package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.time.Duration;
import java.util.Base64;
import java.util.HexFormat;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public final class ReplicaService implements WebSocket.Listener {
    private final String id, token;
    private final URI url;
    private final long quota;
    private final Path dados, eventos;
    private final KeyPair chave;
    private volatile WebSocket socket;
    private volatile boolean autenticada;
    private volatile boolean registada;
    private long usados;
    private CountDownLatch fechada = new CountDownLatch(1);
    private final StringBuilder buffer = new StringBuilder();
    private final java.util.concurrent.ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private ReplicaService(String id, URI url, long quota, String token) throws Exception {
        if (!id.matches("[A-Za-z0-9_-]{1,64}") || quota < 0) throw new IllegalArgumentException("id/quota inválido");
        this.id = id; this.url = url; this.quota = quota; this.token = token;
        dados = Path.of("dados-" + id); eventos = Path.of("eventos-" + id + ".txt");
        Files.createDirectories(dados);
        Path priv = dados.resolve("privada.pk8"), pub = dados.resolve("publica.x509");
        if (Files.exists(priv) && Files.exists(pub)) {
            KeyFactory f = KeyFactory.getInstance("Ed25519");
            chave = new KeyPair(f.generatePublic(new X509EncodedKeySpec(Files.readAllBytes(pub))),
                    f.generatePrivate(new PKCS8EncodedKeySpec(Files.readAllBytes(priv))));
        } else if (!Files.exists(priv) && !Files.exists(pub)) {
            chave = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            Files.write(priv, chave.getPrivate().getEncoded()); Files.write(pub, chave.getPublic().getEncoded());
            restringirAoDono(priv);
            restringirAoDono(pub);
        } else throw new IOException("Par de chaves incompleto");
        try (var files = Files.list(dados)) {
            usados = files.filter(p -> p.toString().endsWith(".bin")).mapToLong(p -> {
                try { return Files.size(p); } catch (IOException e) { throw new RuntimeException(e); }
            }).sum();
        }
        timer.scheduleAtFixedRate(() -> {
            if (autenticada && socket != null) enviar("PUB;tpf-lider;HB;" + id + ";" + usados + ";" + quota);
        }, 0, 2000, TimeUnit.MILLISECONDS);
    }
    private static void restringirAoDono(Path file) throws IOException {
        var posix = Files.getFileAttributeView(file, java.nio.file.attribute.PosixFileAttributeView.class);
        if (posix != null) {
            posix.setPermissions(java.nio.file.attribute.PosixFilePermissions.fromString("rw-------"));
            return;
        }
        var acl = Files.getFileAttributeView(file, java.nio.file.attribute.AclFileAttributeView.class);
        if (acl == null) throw new IOException("Sistema de ficheiros sem ACL para proteger a chave");
        try {
            Process process = new ProcessBuilder("icacls", file.toString(), "/inheritance:r")
                    .redirectErrorStream(true).start();
            if (process.waitFor() != 0) throw new IOException("Falha ao remover permissões herdadas da chave");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Proteção da chave interrompida", e);
        }
        var owner = acl.getOwner();
        var entry = java.nio.file.attribute.AclEntry.newBuilder()
                .setType(java.nio.file.attribute.AclEntryType.ALLOW)
                .setPrincipal(owner)
                .setPermissions(java.nio.file.attribute.AclEntryPermission.values())
                .build();
        acl.setAcl(java.util.List.of(entry));
    }
    private synchronized void evento(String s) {
        try { Files.writeString(eventos, System.currentTimeMillis() + ";" + s + "\n",
                java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND); }
        catch (IOException e) { System.err.println(e.getMessage()); }
    }
    private void enviar(String s) { socket.sendText(s, true); }
    @Override public void onOpen(WebSocket ws) {
        socket = ws; autenticada = false; evento("LIGADO");
        String pub = Base64.getEncoder().encodeToString(chave.getPublic().getEncoded());
        enviar(token == null || registada ? "OLA;" + id : "OLA;" + id + ";" + pub + ";" + token);
        ws.request(1);
    }
    @Override public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
        buffer.append(data);
        if (last) { String message = buffer.toString(); buffer.setLength(0); tratar(message); }
        ws.request(1); return CompletableFuture.completedFuture(null);
    }
    private void tratar(String message) {
        try {
            if (message.startsWith("DESAFIO;")) {
                String nonce = message.substring(8);
                Signature sig = Signature.getInstance("Ed25519"); sig.initSign(chave.getPrivate());
                sig.update(("tpf-registo|" + id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
                enviar("PROVA;" + id + ";" + Base64.getEncoder().encodeToString(sig.sign()));
            } else if (message.equals("AUTENTICADA")) {
                autenticada = true;
                registada = true;
                enviar("SUB;tpf-r-" + id); enviar("SUB;tpf-ctl");
                try (var files = Files.list(dados)) {
                    String inventory = files.filter(p -> p.toString().endsWith(".bin"))
                            .map(p -> p.getFileName().toString().replace(".bin", ""))
                            .collect(java.util.stream.Collectors.joining(","));
                    enviar("PUB;tpf-lider;INVENTARIO;" + id + ";" + inventory);
                }
            } else if (message.startsWith("STORE;")) store(message);
        } catch (Exception e) { evento("ERRO " + e.getMessage()); }
    }
    private synchronized void store(String message) throws Exception {
        String[] p = message.split(";", -1);
        if (p.length != 4 || !p[1].matches("[0-9a-f]{64}")) throw new IOException("STORE inválido");
        String chunk = p[1]; Path bin = dados.resolve(chunk + ".bin"), hdr = dados.resolve(chunk + ".hdr");
        byte[] bytes = Base64.getDecoder().decode(p[3]);
        byte[] header = Base64.getDecoder().decode(p[2]);
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        if (!hash.equals(chunk)) throw new IOException("hash inválido");
        if (Files.exists(bin)) {
            if (!java.util.Arrays.equals(Files.readAllBytes(bin), bytes)) throw new IOException("chunk existente inválido");
            if (Files.exists(hdr) && !java.util.Arrays.equals(Files.readAllBytes(hdr), header))
                throw new IOException("cabeçalho existente inválido");
            if (!Files.exists(hdr)) {
                Path ht = Files.createTempFile(dados, "hdr-", ".tmp");
                try {
                    gravarDuravel(ht, header);
                    Files.move(ht, hdr, StandardCopyOption.ATOMIC_MOVE);
                } finally { Files.deleteIfExists(ht); }
            }
        } else {
            if (usados + bytes.length > quota) { evento("QUOTA " + chunk); return; }
            Path bt = Files.createTempFile(dados, "bin-", ".tmp"), ht = Files.createTempFile(dados, "hdr-", ".tmp");
            try {
                gravarDuravel(bt, bytes); gravarDuravel(ht, header);
                Files.move(bt, bin, StandardCopyOption.ATOMIC_MOVE);
                Files.move(ht, hdr, StandardCopyOption.ATOMIC_MOVE);
                usados += bytes.length; evento("STORE " + chunk);
            } finally { Files.deleteIfExists(bt); Files.deleteIfExists(ht); }
        }
        enviar("PUB;tpf-lider;ACK;" + id + ";" + chunk + ";" + hash);
    }
    private static void gravarDuravel(Path file, byte[] data) throws IOException {
        try (var channel = java.nio.channels.FileChannel.open(file, java.nio.file.StandardOpenOption.WRITE)) {
            java.nio.ByteBuffer buffer = java.nio.ByteBuffer.wrap(data);
            while (buffer.hasRemaining()) channel.write(buffer);
            channel.force(true);
        }
    }
    @Override public CompletionStage<?> onClose(WebSocket ws, int status, String reason) {
        autenticada = false; evento("DESLIGADO"); fechada.countDown(); return CompletableFuture.completedFuture(null);
    }
    @Override public void onError(WebSocket ws, Throwable error) {
        autenticada = false; evento("ERRO " + error.getMessage()); fechada.countDown();
    }
    private void run() throws Exception {
        long espera = 1000;
        while (true) {
            fechada = new CountDownLatch(1);
            try {
                HttpClient.newHttpClient().newWebSocketBuilder().connectTimeout(Duration.ofSeconds(5)).buildAsync(url, this).join();
                fechada.await();
                if (registada) espera = 1000;
            } catch (Exception e) { evento("ERRO " + e.getMessage()); }
            evento("RELIGAR " + espera); Thread.sleep(espera); espera = Math.min(30000, espera * 2);
        }
    }
    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4) throw new IllegalArgumentException("ReplicaService <id> <url> <quotaBytes> [token]");
        new ReplicaService(args[0], URI.create(args[1]), Long.parseLong(args[2]), args.length == 4 ? args[3] : null).run();
    }
}

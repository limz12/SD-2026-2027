package tpf;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.KeyFactory;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

/** Autenticação por ligação e encaminhamento pub/sub. */
public final class PubSubHub extends WebSocketServer {
    private static final SecureRandom RANDOM = new SecureRandom();
    private record Token(long criado) { }
    private static final class Ligacao {
        String id, chave, nonce;
        boolean desafiada, autenticada, novo;
    }
    private final Map<WebSocket, Ligacao> ligacoes = new HashMap<>();
    public final Map<WebSocket, Set<String>> subscricoes = new HashMap<>();
    private final Map<String, Token> tokens = new HashMap<>();
    private final Map<String, String> chaves = new HashMap<>();
    private final Path ficheiro;
    private final BiConsumer<String, String> mensagem;
    private final java.util.function.Consumer<String> evento;
    public PubSubHub(Path dados, BiConsumer<String, String> mensagem,
            java.util.function.Consumer<String> evento) throws IOException {
        this(dados, mensagem, evento, Wire.PORTO);
    }
    PubSubHub(Path dados, BiConsumer<String, String> mensagem,
            java.util.function.Consumer<String> evento, int porto) throws IOException {
        super(new InetSocketAddress(porto));
        this.ficheiro = dados.resolve("replicas.txt"); this.mensagem = mensagem; this.evento = evento;
        if (Files.exists(ficheiro)) for (String linha : Files.readAllLines(ficheiro)) {
            String[] p = linha.split(";", -1);
            if (p.length != 2) throw new IOException("replicas.txt inválido");
            chaves.put(p[0], p[1]);
        }
    }
    public synchronized String gerarToken() {
        byte[] bytes = new byte[32]; RANDOM.nextBytes(bytes);
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
        tokens.put(token, new Token(System.currentTimeMillis())); return token;
    }
    public synchronized void remover(String id) throws IOException {
        String anterior = chaves.remove(id);
        try { gravar(); }
        catch (IOException e) { if (anterior != null) chaves.put(id, anterior); throw e; }
        for (var entry : ligacoes.entrySet()) if (id.equals(entry.getValue().id)) entry.getKey().close();
    }
    private void gravar() throws IOException {
        Path tmp = Files.createTempFile(ficheiro.getParent(), "replicas-", ".tmp");
        try {
            StringBuilder b = new StringBuilder();
            for (var e : chaves.entrySet()) b.append(e.getKey()).append(';').append(e.getValue()).append('\n');
            Files.writeString(tmp, b.toString());
            Files.move(tmp, ficheiro, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(tmp); }
    }
    public synchronized void publish(String topico, String corpo) {
        for (var e : subscricoes.entrySet()) if (e.getValue().contains(topico) && e.getKey().isOpen())
            e.getKey().send(corpo);
    }
    @Override public synchronized void onOpen(WebSocket conn, ClientHandshake handshake) {
        ligacoes.put(conn, new Ligacao()); subscricoes.put(conn, new HashSet<>());
    }
    @Override public synchronized void onClose(WebSocket conn, int code, String reason, boolean remote) {
        ligacoes.remove(conn); subscricoes.remove(conn);
    }
    private void erro(WebSocket conn, String motivo) { evento.accept("ERRO " + motivo); conn.close(); }
    @Override public synchronized void onMessage(WebSocket conn, String texto) {
        Ligacao l = ligacoes.get(conn);
        if (l == null) return;
        try {
            String[] p = texto.split(";", -1);
            if (!l.desafiada && p[0].equals("OLA") && (p.length == 2 || p.length == 4)
                    && p[1].matches("[A-Za-z0-9_-]{1,64}")) {
                l.id = p[1]; l.novo = !chaves.containsKey(l.id);
                if (l.novo) {
                    if (p.length != 4 || !tokens.containsKey(p[3])
                            || System.currentTimeMillis() - tokens.get(p[3]).criado() >= Wire.TOKEN_VALIDADE_MS)
                        throw new IllegalArgumentException("token inválido");
                    l.chave = p[2]; l.nonce = p[3];
                } else {
                    if (p.length != 2) throw new IllegalArgumentException("chave divergente");
                    l.chave = chaves.get(l.id);
                }
                byte[] nonce = new byte[32]; RANDOM.nextBytes(nonce);
                l.desafiada = true;
                conn.setAttachment(Base64.getEncoder().encodeToString(nonce));
                conn.send("DESAFIO;" + conn.<String>getAttachment()); return;
            }
            if (l.desafiada && !l.autenticada && p[0].equals("PROVA") && p.length == 3) {
                if (!verificarProva(l, p[1], p[2], conn.getAttachment())) throw new IllegalArgumentException("prova inválida");
                if (l.novo) {
                    if (chaves.containsKey(l.id)) throw new IllegalArgumentException("id já registado");
                    Token token = tokens.get(l.nonce);
                    if (token == null || System.currentTimeMillis() - token.criado() >= Wire.TOKEN_VALIDADE_MS)
                        throw new IllegalArgumentException("token expirado");
                    chaves.put(l.id, l.chave);
                    try { gravar(); }
                    catch (IOException e) { chaves.remove(l.id); throw e; }
                    tokens.remove(l.nonce);
                }
                l.autenticada = true; conn.setAttachment(null); conn.send("AUTENTICADA"); return;
            }
            if (!l.autenticada) throw new IllegalArgumentException("ordem inválida");
            if (p[0].equals("SUB") && p.length == 2 &&
                    (p[1].equals("tpf-r-" + l.id) || p[1].equals("tpf-ctl"))) {
                subscricoes.get(conn).add(p[1]); return;
            }
            if (texto.startsWith("PUB;tpf-lider;") && texto.length() > 14) {
                mensagem.accept(l.id, texto.substring(14)); return;
            }
            throw new IllegalArgumentException("tópico ou mensagem inválida");
        } catch (Exception e) { erro(conn, e.getMessage()); }
    }
    public boolean verificarProva(Ligacao l, String id, String assinatura, String nonce) throws Exception {
        if (!l.id.equals(id)) return false;
        Signature sig = Signature.getInstance("Ed25519");
        sig.initVerify(KeyFactory.getInstance("Ed25519").generatePublic(
                new X509EncodedKeySpec(Base64.getDecoder().decode(l.chave))));
        sig.update(("tpf-registo|" + id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
        return sig.verify(Base64.getDecoder().decode(assinatura));
    }
    @Override public void onError(WebSocket conn, Exception ex) { evento.accept("ERRO " + ex.getMessage()); }
    @Override public void onStart() { }
}

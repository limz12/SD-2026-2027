package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import org.java_websocket.WebSocket;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PubSubHubTest {
    @TempDir Path dados;

    private static final class Connection {
        boolean open = true;
        Object attachment;
        List<String> sent = new ArrayList<>();
        WebSocket socket = (WebSocket) Proxy.newProxyInstance(WebSocket.class.getClassLoader(),
                new Class<?>[]{WebSocket.class}, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "hashCode": return System.identityHashCode(proxy);
                        case "equals": return proxy == args[0];
                        case "isOpen": return open;
                        case "close": open = false; return null;
                        case "send": sent.add((String) args[0]); return null;
                        case "setAttachment": attachment = args[0]; return null;
                        case "getAttachment": return attachment;
                        default: return null;
                    }
                });
    }

    static String prova(KeyPair key, String id, String nonce) throws Exception {
        Signature signature = Signature.getInstance("Ed25519");
        signature.initSign(key.getPrivate());
        signature.update(("tpf-registo|" + id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
        return Base64.getEncoder().encodeToString(signature.sign());
    }

    @Test void registoEReconexaoComProvaNova() throws Exception {
        PubSubHub hub = new PubSubHub(dados, (id, message) -> { }, event -> { });
        KeyPair key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        String publicKey = Base64.getEncoder().encodeToString(key.getPublic().getEncoded());
        Connection first = new Connection(); hub.onOpen(first.socket, null);
        hub.onMessage(first.socket, "OLA;a;" + publicKey + ";" + hub.gerarToken());
        String oldNonce = first.sent.get(0).substring(8);
        hub.onMessage(first.socket, "PROVA;a;" + prova(key, "a", oldNonce));
        assertTrue(first.open);
        assertTrue(Files.readString(dados.resolve("replicas.txt")).contains("a;"));

        Connection second = new Connection(); hub.onOpen(second.socket, null);
        hub.onMessage(second.socket, "OLA;a");
        hub.onMessage(second.socket, "PROVA;a;" + prova(key, "a", oldNonce));
        assertFalse(second.open);

        Connection third = new Connection(); hub.onOpen(third.socket, null);
        hub.onMessage(third.socket, "OLA;a");
        hub.onMessage(third.socket, "PROVA;a;" + prova(key, "a", third.sent.get(0).substring(8)));
        assertTrue(third.open);
    }

    @Test void rejeitaOrdemTopicoEReutilizacaoDeToken() throws Exception {
        PubSubHub hub = new PubSubHub(dados, (id, message) -> { }, event -> { });
        Connection early = new Connection(); hub.onOpen(early.socket, null);
        hub.onMessage(early.socket, "SUB;tpf-r-a");
        assertFalse(early.open);

        KeyPair key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        String publicKey = Base64.getEncoder().encodeToString(key.getPublic().getEncoded());
        String token = hub.gerarToken();
        Connection valid = new Connection(); hub.onOpen(valid.socket, null);
        hub.onMessage(valid.socket, "OLA;a;" + publicKey + ";" + token);
        hub.onMessage(valid.socket, "PROVA;a;" + prova(key, "a", valid.sent.get(0).substring(8)));
        hub.onMessage(valid.socket, "SUB;tpf-r-b");
        assertFalse(valid.open);

        Connection reused = new Connection(); hub.onOpen(reused.socket, null);
        hub.onMessage(reused.socket, "OLA;b;" + publicKey + ";" + token);
        assertFalse(reused.open);
        assertFalse(Files.readString(dados.resolve("replicas.txt")).contains("b;"));
    }

    @Test void provaDeOutraChaveNaoRegista() throws Exception {
        PubSubHub hub = new PubSubHub(dados, (id, message) -> { }, event -> { });
        KeyPair expected = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        KeyPair attacker = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        Connection connection = new Connection(); hub.onOpen(connection.socket, null);
        hub.onMessage(connection.socket, "OLA;a;" +
                Base64.getEncoder().encodeToString(expected.getPublic().getEncoded()) + ";" + hub.gerarToken());
        hub.onMessage(connection.socket, "PROVA;a;" + prova(attacker, "a", connection.sent.get(0).substring(8)));
        assertFalse(connection.open);
        assertFalse(Files.exists(dados.resolve("replicas.txt")));
    }
}

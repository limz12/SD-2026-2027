package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.util.Base64;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WebSocketIntegrationTest {
    @TempDir Path dados;

    @Test void autenticaEEncaminhaPorLigacaoReal() throws Exception {
        int port;
        try (ServerSocket available = new ServerSocket(0)) { port = available.getLocalPort(); }
        LinkedBlockingQueue<String> incoming = new LinkedBlockingQueue<>();
        PubSubHub hub = new PubSubHub(dados, (id, message) -> incoming.offer(id + ":" + message), s -> { }, port);
        hub.start();
        WebSocket socket = null;
        try {
            LinkedBlockingQueue<String> received = new LinkedBlockingQueue<>();
            WebSocket.Listener listener = new WebSocket.Listener() {
                @Override public void onOpen(WebSocket webSocket) { webSocket.request(1); }
                @Override public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                    received.offer(data.toString()); webSocket.request(1);
                    return CompletableFuture.completedFuture(null);
                }
            };
            for (int attempt = 0; attempt < 20 && socket == null; attempt++) {
                try {
                    socket = HttpClient.newHttpClient().newWebSocketBuilder()
                            .buildAsync(URI.create("ws://127.0.0.1:" + port), listener).join();
                } catch (RuntimeException e) { Thread.sleep(50); }
            }
            assertNotNull(socket);
            var key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            String publicKey = Base64.getEncoder().encodeToString(key.getPublic().getEncoded());
            socket.sendText("OLA;r1;" + publicKey + ";" + hub.gerarToken(), true).join();
            String challenge = received.poll(3, TimeUnit.SECONDS);
            assertNotNull(challenge);
            assertTrue(challenge.startsWith("DESAFIO;"));
            socket.sendText("PROVA;r1;" + PubSubHubTest.prova(key, "r1", challenge.substring(8)), true).join();
            assertEquals("AUTENTICADA", received.poll(3, TimeUnit.SECONDS));
            socket.sendText("SUB;tpf-r-r1", true).join();
            socket.sendText("PUB;tpf-lider;HB;r1;0;100000", true).join();
            assertEquals("r1:HB;r1;0;100000", incoming.poll(3, TimeUnit.SECONDS));
            hub.publish("tpf-r-r1", "STORE;example");
            assertEquals("STORE;example", received.poll(3, TimeUnit.SECONDS));
        } finally {
            if (socket != null) socket.abort();
            hub.stop(1000);
        }
    }
}

package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.net.http.WebSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ReplicaServiceProtocolTest {
    @TempDir Path pasta;

    private static final class Ligacao {
        final WebSocket.Listener listener;
        final BlockingQueue<String> enviadas = new LinkedBlockingQueue<>();
        final WebSocket socket;
        Ligacao(WebSocket.Listener listener) {
            this.listener = listener;
            socket = (WebSocket) Proxy.newProxyInstance(WebSocket.class.getClassLoader(),
                new Class<?>[] { WebSocket.class }, (proxy, metodo, args) -> switch (metodo.getName()) {
                    case "sendText" -> { enviadas.add(args[0].toString()); yield CompletableFuture.completedFuture(proxy); }
                    case "request", "abort" -> null;
                    case "toString" -> "websocket-teste";
                    default -> throw new UnsupportedOperationException(metodo.getName());
                });
        }
        String receber() throws Exception {
            String mensagem = enviadas.poll(5, TimeUnit.SECONDS);
            assertNotNull(mensagem, "A replica nao enviou a mensagem esperada");
            return mensagem;
        }
        void enviar(String texto) throws Exception {
            listener.onText(socket, texto, true).toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        void autenticar() throws Exception {
            assertEquals("OLA;A", receber());
            enviar("DESAFIO;" + Base64.getEncoder().encodeToString(new byte[32]));
            assertTrue(receber().startsWith("PROVA;A;"));
            enviar("AUTENTICADO;A");
            assertEquals("SUB;tpf-r-A", receber());
            assertEquals("SUB;tpf-ctl", receber());
            assertEquals("PUB;tpf-lider;INVENTARIO;A;espontaneo;0;", receber());
        }
    }

    @Test void autenticaRespondeAOperacoesEReenviaInventarioEManifestoNoHbAposReligar() throws Exception {
        Path dados = Files.createDirectory(pasta.resolve("dados-A"));
        ReplicaService servico = new ReplicaService("A", URI.create("ws://localhost:8765"), 8192, dados);
        BlockingQueue<Ligacao> ligacoes = new LinkedBlockingQueue<>();
        WebSocket.Builder builder = (WebSocket.Builder) Proxy.newProxyInstance(WebSocket.Builder.class.getClassLoader(),
            new Class<?>[] { WebSocket.Builder.class }, (proxy, metodo, args) -> {
                if (metodo.getName().equals("buildAsync")) {
                    Ligacao ligacao = new Ligacao((WebSocket.Listener) args[1]);
                    ligacoes.add(ligacao);
                    ligacao.listener.onOpen(ligacao.socket);
                    return CompletableFuture.completedFuture(ligacao.socket);
                }
                return proxy;
            });
        AtomicReference<Throwable> erro = new AtomicReference<>();
        Thread processo = new Thread(() -> {
            try { servico.executar(null, () -> builder); }
            catch (InterruptedException esperado) { Thread.currentThread().interrupt(); }
            catch (Throwable e) { erro.set(e); }
        });
        processo.start();
        try {
            Ligacao primeira = ligacoes.poll(5, TimeUnit.SECONDS);
            assertNotNull(primeira);
            primeira.autenticar();
            MensagemWire hb = Wire.decode(Wire.decode(primeira.receber()).campos().get(1));
            assertEquals(6, hb.campos().size());
            assertEquals("0", hb.campos().get(5));
            String manifesto = "MANIFESTO;12;" + "a".repeat(64) + ";1;"
                + Base64.getEncoder().encodeToString(new byte[32]) + ";"
                + Base64.getEncoder().encodeToString(new byte[12]) + ";AA==";
            primeira.enviar(manifesto);
            primeira.enviar("MANIFESTO?;p1");
            assertEquals("PUB;tpf-lider;" + manifesto, primeira.receber());
            primeira.listener.onClose(primeira.socket, 1000, "reinicio");
            Ligacao segunda = ligacoes.poll(5, TimeUnit.SECONDS);
            assertNotNull(segunda);
            segunda.autenticar();
            hb = Wire.decode(Wire.decode(segunda.receber()).campos().get(1));
            assertEquals("12", hb.campos().get(5));
            assertNull(erro.get());
        } finally {
            processo.interrupt();
            processo.join(5000);
            assertFalse(processo.isAlive());
        }
    }
}

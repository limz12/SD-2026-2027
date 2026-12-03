package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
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

class PubSubHubProtocolTest {
    @TempDir Path pasta;
    private static final String HASH = "a".repeat(64);

    private static final class Ligacao {
        final List<String> enviadas = new ArrayList<>();
        boolean aberta = true;
        final WebSocket socket = (WebSocket) Proxy.newProxyInstance(WebSocket.class.getClassLoader(),
            new Class<?>[] { WebSocket.class }, (proxy, metodo, args) -> {
                return switch (metodo.getName()) {
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> "ligacao-teste";
                    case "isOpen" -> aberta;
                    case "send" -> { enviadas.add((String) args[0]); yield null; }
                    case "close" -> { aberta = false; yield null; }
                    default -> throw new UnsupportedOperationException(metodo.getName());
                };
            });
    }

    private Ligacao autenticar(PubSubHub hub, String id) throws Exception {
        KeyPair par = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        Ligacao ligacao = new Ligacao();
        hub.onOpen(ligacao.socket, null);
        hub.onMessage(ligacao.socket, "OLA;" + id + ";"
            + Base64.getEncoder().encodeToString(par.getPublic().getEncoded()) + ";" + hub.gerarToken());
        String nonce = Wire.decode(ligacao.enviadas.get(0)).campos().get(0);
        Signature assinatura = Signature.getInstance("Ed25519");
        assinatura.initSign(par.getPrivate());
        assinatura.update(("tpf-registo|" + id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
        hub.onMessage(ligacao.socket, "PROVA;" + id + ";"
            + Base64.getEncoder().encodeToString(assinatura.sign()));
        assertEquals("AUTENTICADO;" + id, ligacao.enviadas.get(1));
        return ligacao;
    }

    @Test void hubRejeitaIdentidadeDiferenteAntesDoCallback() throws Exception {
        List<PubSubHub.Publicacao> recebidas = new ArrayList<>();
        PubSubHub hub = new PubSubHub(new InetSocketAddress("127.0.0.1", 0), pasta,
            recebidas::add, System::nanoTime);
        Ligacao ligacao = autenticar(hub, "A");
        hub.onMessage(ligacao.socket, "PUB;tpf-lider;POSSE;B;p1;" + HASH);
        assertFalse(ligacao.aberta);
        assertTrue(recebidas.isEmpty());
        assertTrue(Files.readString(pasta.resolve("eventos-lider.txt")).contains(";ERRO;"));
    }

    @Test void hubEncaminhaRespostaValidaComIdentidadeAutenticada() throws Exception {
        List<PubSubHub.Publicacao> recebidas = new ArrayList<>();
        PubSubHub hub = new PubSubHub(new InetSocketAddress("127.0.0.1", 0), pasta,
            recebidas::add, System::nanoTime);
        Ligacao ligacao = autenticar(hub, "A");
        hub.onMessage(ligacao.socket, "PUB;tpf-lider;INVENTARIO;A;p1;0;");
        assertTrue(ligacao.aberta);
        assertEquals(1, recebidas.size());
        assertEquals("A", recebidas.get(0).id());
        assertEquals("INVENTARIO;A;p1;0;", recebidas.get(0).mensagem());
    }
}

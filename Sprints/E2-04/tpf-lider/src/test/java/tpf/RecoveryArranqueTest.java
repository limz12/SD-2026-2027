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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.java_websocket.WebSocket;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RecoveryArranqueTest {
    @TempDir Path pasta;
    final class Cliente {
        final PubSubHub hub;
        final String id;
        final KeyPair chave;
        final Sealed chunk;
        final MensagemWire manifesto;
        final List<String> recebidas = new CopyOnWriteArrayList<>();
        final WebSocket socket;
        boolean aberta = true;
        Cliente(PubSubHub hub, String id, KeyPair chave, Sealed chunk, MensagemWire manifesto) {
            this.hub = hub; this.id = id; this.chave = chave; this.chunk = chunk; this.manifesto = manifesto;
            socket = (WebSocket) Proxy.newProxyInstance(WebSocket.class.getClassLoader(),
                new Class<?>[] { WebSocket.class }, (proxy, metodo, args) -> switch (metodo.getName()) {
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> id;
                    case "isOpen" -> aberta;
                    case "close" -> { aberta = false; yield null; }
                    case "send" -> { responder(args[0].toString()); yield null; }
                    default -> throw new UnsupportedOperationException(metodo.getName());
                });
        }
        void responder(String texto) {
            recebidas.add(texto);
            MensagemWire m = Wire.decode(texto);
            Base64.Encoder b = Base64.getEncoder();
            switch (m.tipo()) {
                case MANIFESTO_PEDIDO -> publicar(manifesto.encode());
                case INVENTARIO_PEDIDO -> publicar("INVENTARIO;" + id + ";" + m.campos().get(0) + ";1;" + chunk.id());
                case FETCH -> publicar(Wire.encode(MensagemWire.Tipo.DATA, id, m.campos().get(0), chunk.id(), "1",
                    b.encodeToString(chunk.salt()), b.encodeToString(chunk.nonce()), b.encodeToString(chunk.ciphertext())));
                default -> { }
            }
        }
        void publicar(String mensagem) { hub.onMessage(socket, "PUB;tpf-lider;" + mensagem); }
        void autenticar() throws Exception {
            hub.onOpen(socket, null); hub.onMessage(socket, "OLA;" + id);
            String nonce = Wire.decode(recebidas.get(0)).campos().get(0);
            Signature prova = Signature.getInstance("Ed25519"); prova.initSign(chave.getPrivate());
            prova.update(("tpf-registo|" + id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
            hub.onMessage(socket, "PROVA;" + id + ";" + Base64.getEncoder().encodeToString(prova.sign()));
            assertTrue(recebidas.contains("AUTENTICADO;" + id));
            hub.onMessage(socket, "SUB;tpf-r-" + id); hub.onMessage(socket, "SUB;tpf-ctl");
            publicar("INVENTARIO;" + id + ";espontaneo;1;" + chunk.id());
            publicar("HB;" + id + ";" + System.currentTimeMillis() + ";8000000;" + chunk.ciphertext().length + ";1;1");
        }
    }

    @Test void soComChaveERegistoDeReplicasAutenticaRecuperaERetomaSemVoltarACifrarOPrefixo() throws Exception {
        ChunkCrypto crypto = new ChunkCrypto(new byte[32]);
        Chunk chunk = new Chunk();
        for (int i = 1; i <= 3; i++) chunk.adicionar(new Registo(i, 123, "1", "2", "registo-" + i));
        Sealed sealed = crypto.seal(chunk.selar(4096));
        Path origem = Files.createDirectory(pasta.resolve("origem"));
        Catalog catalogoOrigem = new Catalog(origem);
        catalogoOrigem.adicionar(new ChunkSelado(sealed.id(), 1, 3, sealed.ciphertext().length));
        catalogoOrigem.confirmar(sealed.id(), "A"); catalogoOrigem.confirmar(sealed.id(), "B");
        MensagemWire manifesto = catalogoOrigem.criarManifesto(crypto);
        Path lider = Files.createDirectory(pasta.resolve("lider"));
        KeyPair a = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        KeyPair b = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        Files.write(lider.resolve("master.key"), new byte[32]);
        Files.writeString(lider.resolve("replicas.txt"), "A;" + Base64.getEncoder().encodeToString(a.getPublic().getEncoded())
            + "\nB;" + Base64.getEncoder().encodeToString(b.getPublic().getEncoded()) + "\n");
        assertTrue(LeaderBot.precisaRecuperacaoTotal(lider));
        try (EscritaReplicada escrita = new EscritaReplicada(lider, crypto)) {
            PubSubHub hub = new PubSubHub(new InetSocketAddress("127.0.0.1", 0), lider, escrita::receber, System::nanoTime);
            escrita.prepararRecuperacao(hub::publish, hub.idsRegistados(), 150, 100);
            Cliente replicaA = new Cliente(hub, "A", a, sealed, manifesto);
            Cliente replicaB = new Cliente(hub, "B", b, sealed, manifesto);
            replicaA.autenticar(); replicaB.autenticar(); escrita.aguardarFila().get(3, TimeUnit.SECONDS);
            assertTrue(escrita.catalogo().snapshot().isEmpty());
            assertTrue(replicaA.recebidas.stream().noneMatch(m -> m.startsWith("DELETE;")));
            Recovery.ResultadoTotal resultado = escrita.recuperarTudo().get(5, TimeUnit.SECONDS);
            assertEquals(3, resultado.ultimoLsn()); assertEquals(1, resultado.versaoManifesto());
            assertTrue(replicaA.recebidas.stream().noneMatch(m -> m.startsWith("MANIFESTO;")));
            List<ChunkSelado> novos = new ArrayList<>();
            try (RegistoLog log = new RegistoLog(lider.resolve("registos.log"))) {
                try (ArquivoLocal arquivo = new ArquivoLocal(log, new byte[32], lider, novos::add,
                        escrita.catalogo().snapshot().stream().map(EntradaCatalogo::chunk).toList())) {
                    assertTrue(novos.isEmpty(), "O prefixo recuperado nao deve voltar a ser selado");
                    assertEquals(4, arquivo.registar("1", "2", "apos recuperacao").getLsn());
                }
            }
            assertEquals(1, novos.size()); assertEquals(4, novos.get(0).lsnDe());
            assertNotEquals(sealed.id(), novos.get(0).id());
            // Um segundo arranque combina o prefixo do catalogo com o novo chunk local.
            try (RegistoLog log = new RegistoLog(lider.resolve("registos.log"));
                 ArquivoLocal arquivo = new ArquivoLocal(log, new byte[32], lider, ignorado -> {},
                     escrita.catalogo().snapshot().stream().map(EntradaCatalogo::chunk).toList())) {
                assertEquals(4, log.getUltimoLsn());
            }
            escrita.iniciar(hub::publish); escrita.aguardarFila().get(3, TimeUnit.SECONDS);
            assertEquals(3, escrita.recuperar(1, 3).get(3, TimeUnit.SECONDS).registos().size());
            assertFalse(LeaderBot.precisaRecuperacaoTotal(lider));
        }
    }

    @Test void primeiroArranqueNaoRecuperaEChaveAusenteComDadosNaoEGeradaDeNovo() throws Exception {
        assertFalse(LeaderBot.precisaRecuperacaoTotal(pasta));
        Files.writeString(pasta.resolve("catalogo.txt"), "");
        assertThrows(java.io.IOException.class, () -> LeaderBot.verificarChaveAusente(pasta));
        Files.write(pasta.resolve("master.key"), new byte[32]);
        assertFalse(LeaderBot.precisaRecuperacaoTotal(pasta));
        Files.writeString(pasta.resolve("recuperacao-total.pending"), "interrompida");
        assertTrue(LeaderBot.precisaRecuperacaoTotal(pasta));
    }
}

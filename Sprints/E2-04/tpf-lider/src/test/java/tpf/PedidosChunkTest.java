package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class PedidosChunkTest {
    private static MensagemWire data(String replica, String pedido, Sealed s) {
        Base64.Encoder b = Base64.getEncoder();
        return Wire.decode("DATA;" + replica + ";" + pedido + ";" + s.id() + ";1;"
            + b.encodeToString(s.salt()) + ";" + b.encodeToString(s.nonce()) + ";" + b.encodeToString(s.ciphertext()));
    }
    @Test void descartaIdentidadePedidoEChunkErradosEAceitaARespostaCorreta() throws Exception {
        var enviadas = new LinkedBlockingQueue<String>();
        Sealed s = new ChunkCrypto(new byte[32]).seal(new byte[4096]);
        Sealed outro = new ChunkCrypto(new byte[32]).seal(new byte[4096]);
        try (PedidosChunk pedidos = new PedidosChunk((t,m) -> { enviadas.add(m); return true; }, (t,d) -> {}, 5000)) {
            var futuro = pedidos.pedir("A", s.id());
            String pedido = Wire.decode(enviadas.take()).campos().get(0);
            pedidos.onData("B", data("B", pedido, s));
            pedidos.onData("A", data("A", "atrasado", s));
            pedidos.onData("A", data("A", pedido, outro));
            assertFalse(futuro.isDone());
            pedidos.onData("A", data("A", pedido, s));
            assertArrayEquals(s.ciphertext(), futuro.get(1, TimeUnit.SECONDS).chunk().ciphertext());
            pedidos.onData("A", data("A", pedido, outro));
            assertArrayEquals(s.ciphertext(), futuro.get().chunk().ciphertext());
        }
    }
    @Test void timeoutTentaReplicaSeguinteSemEventoDeIntegridade() throws Exception {
        var enviadas = new LinkedBlockingQueue<String>();
        var eventos = new LinkedBlockingQueue<String>();
        Sealed s = new ChunkCrypto(new byte[32]).seal(new byte[4096]);
        try (PedidosChunk pedidos = new PedidosChunk((t,m) -> { enviadas.add(t + "|" + m); return true; },
                (t,d) -> eventos.add(t), 150)) {
            var futuro = pedidos.pedirPrimeiroValido(s.id(), List.of("A", "B"));
            assertTrue(enviadas.poll(1, TimeUnit.SECONDS).startsWith("tpf-r-A|FETCH;"));
            String segunda = enviadas.poll(2, TimeUnit.SECONDS);
            assertNotNull(segunda); assertTrue(segunda.startsWith("tpf-r-B|FETCH;"));
            String pedido = Wire.decode(segunda.split("\\|", 2)[1]).campos().get(0);
            pedidos.onData("B", data("B", pedido, s));
            assertEquals("B", futuro.get(1, TimeUnit.SECONDS).replica());
            assertTrue(eventos.isEmpty());
        }
    }
}

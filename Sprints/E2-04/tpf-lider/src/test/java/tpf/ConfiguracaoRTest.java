package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ConfiguracaoRTest {
    @TempDir Path pasta;
    final class Ambiente implements AutoCloseable {
        final ChunkCrypto crypto = new ChunkCrypto(new byte[32]);
        final Sealed sealed = crypto.seal(new byte[4096]);
        final EscritaReplicada escrita;
        final Map<String, Set<String>> fisicas = new ConcurrentHashMap<>();
        final CountDownLatch quatro = new CountDownLatch(1), tres = new CountDownLatch(1);
        volatile boolean autoAck = true, responderInventarios = true;
        Ambiente() throws Exception {
            Path selados = Files.createDirectory(pasta.resolve("selados"));
            Base64.Encoder b = Base64.getEncoder();
            Files.write(selados.resolve(sealed.id() + ".bin"), sealed.ciphertext());
            Files.writeString(selados.resolve(sealed.id() + ".hdr"), "1;" + b.encodeToString(sealed.salt()) + ";" + b.encodeToString(sealed.nonce()));
            escrita = new EscritaReplicada(pasta, crypto);
            for (String id : List.of("A", "B", "C", "D")) {
                fisicas.put(id, ConcurrentHashMap.newKeySet());
                escrita.registry().onHeartbeat(id, Wire.decode("HB;" + id + ";0;" + (id.equals("B") ? 2000000 : 8000000)));
            }
            escrita.iniciar(this::enviar); fila();
        }
        int total() { return fisicas.values().stream().mapToInt(Set::size).sum(); }
        void fila() throws Exception { escrita.aguardarFila().get(3, TimeUnit.SECONDS); escrita.aguardarFila().get(3, TimeUnit.SECONDS); }
        void submeter() { escrita.submeter(new ChunkSelado(sealed.id(), 1, 10, sealed.ciphertext().length)); }
        void ack(String id) { escrita.receber(new PubSubHub.Publicacao(id, "ACK;" + id + ";" + sealed.id() + ";" + sealed.id(), () -> true)); }
        boolean enviar(String topico, String texto) {
            MensagemWire m = Wire.decode(texto);
            String id = topico.startsWith("tpf-r-") ? topico.substring(6) : null;
            switch (m.tipo()) {
                case STORE -> {
                    fisicas.get(id).add(sealed.id());
                    if (total() == 3) tres.countDown(); if (total() == 4) quatro.countDown();
                    if (autoAck) ack(id);
                }
                case DELETE -> fisicas.get(id).remove(m.campos().get(0));
                case INVENTARIO_PEDIDO -> {
                    if (responderInventarios) fisicas.forEach((replica, chunks) -> escrita.receber(new PubSubHub.Publicacao(replica,
                        "INVENTARIO;" + replica + ";" + m.campos().get(0) + ";" + chunks.size() + ";"
                            + String.join(",", chunks), () -> true)));
                }
                case POSSE_PEDIDO -> {
                    try {
                        MessageDigest hash = MessageDigest.getInstance("SHA-256");
                        hash.update(Base64.getDecoder().decode(m.campos().get(4)));
                        hash.update(sealed.ciphertext(), Integer.parseInt(m.campos().get(2)), Integer.parseInt(m.campos().get(3)));
                        escrita.receber(new PubSubHub.Publicacao(id, "POSSE;" + id + ";" + m.campos().get(0)
                            + ";" + java.util.HexFormat.of().formatHex(hash.digest()), () -> true));
                    } catch (Exception e) { throw new IllegalStateException(e); }
                }
                default -> { }
            }
            return true;
        }
        @Override public void close() throws Exception { escrita.close(); }
    }

    @Test void convergeDeTresParaDoisQuatroETresComCopiasFisicasEConfirmadas() throws Exception {
        try (Ambiente a = new Ambiente()) {
            a.submeter(); assertTrue(a.tres.await(3, TimeUnit.SECONDS)); a.fila();
            assertEquals(3, a.escrita.catalogo().copias(a.sealed.id()).size());
            assertEquals(2, a.escrita.configurarR(2).get());
            a.escrita.reconciler().ronda().get(3, TimeUnit.SECONDS); a.fila();
            assertEquals(2, a.total()); assertEquals(2, a.escrita.catalogo().copias(a.sealed.id()).size());
            assertEquals(4, a.escrita.configurarR(4).get());
            assertTrue(a.quatro.await(3, TimeUnit.SECONDS)); a.fila();
            assertEquals(4, a.total()); assertEquals(4, a.escrita.catalogo().copias(a.sealed.id()).size());
            assertEquals(3, a.escrita.catalogo().acksParaDuravel());
            a.escrita.configurarR(3).get(); a.escrita.reconciler().ronda().get(3, TimeUnit.SECONDS); a.fila();
            assertEquals(3, a.total()); assertEquals(3, a.escrita.catalogo().copias(a.sealed.id()).size());
            assertFalse(a.fisicas.get("B").contains(a.sealed.id()));
        }
    }

    @Test void novosChunksUsamRAtualEmVezDoValorDeArranque() throws Exception {
        try (Ambiente a = new Ambiente()) {
            a.escrita.configurarR(4).get(); a.fila();
            a.submeter(); assertTrue(a.quatro.await(3, TimeUnit.SECONDS)); a.fila();
            assertEquals(4, a.escrita.catalogo().copias(a.sealed.id()).size());
        }
    }

    @Test void reduzirRConservaAcksEmTransitoParaPermitirRemoverExcesso() throws Exception {
        try (Ambiente a = new Ambiente()) {
            a.autoAck = false; a.responderInventarios = false;
            a.submeter(); assertTrue(a.tres.await(3, TimeUnit.SECONDS)); a.fila();
            assertTrue(a.escrita.catalogo().copias(a.sealed.id()).isEmpty());
            a.escrita.configurarR(2).get();
            a.fisicas.forEach((id, chunks) -> { if (!chunks.isEmpty()) a.ack(id); }); a.fila();
            a.escrita.reconciler().ronda().get(3, TimeUnit.SECONDS); a.fila();
            assertEquals(2, a.total()); assertEquals(2, a.escrita.catalogo().copias(a.sealed.id()).size());
            assertFalse(Files.readString(pasta.resolve("eventos-lider.txt")).contains(";ACK-REJEITADO;"));
            assertTrue(a.escrita.registry().snapshot().stream().allMatch(r -> r.reservados() == 0));
        }
    }

    @Test void mudancaDeRRecalculaLimiarEIsolaInstanciasSemAlterarWireGlobal() throws Exception {
        Catalog catalogo = new Catalog(pasta);
        String id = "a".repeat(64);
        catalogo.adicionar(new ChunkSelado(id, 1, 2, 4096)); catalogo.confirmar(id, "A"); catalogo.confirmar(id, "B");
        Catalog outro = new Catalog(Files.createDirectory(pasta.resolve("outro")));
        catalogo.configurarR(4);
        assertEquals(EntradaCatalogo.Estado.SELADO, catalogo.entrada(id).estado());
        assertEquals(3, catalogo.acksParaDuravel()); assertEquals(Wire.R, outro.fatorReplicacao());
        catalogo.configurarR(2); assertEquals(EntradaCatalogo.Estado.DURAVEL, catalogo.entrada(id).estado());
        byte[] antes = Files.readAllBytes(pasta.resolve("catalogo.txt"));
        assertThrows(IllegalArgumentException.class, () -> catalogo.configurarR(0));
        assertThrows(IllegalArgumentException.class, () -> catalogo.configurarR(Wire.W_MIN - 1));
        assertEquals(2, catalogo.fatorReplicacao()); assertArrayEquals(antes, Files.readAllBytes(pasta.resolve("catalogo.txt")));
    }

    @Test void reduzirLimiarRegistaDurabilidadeDasConfirmacoesJaExistentes() throws Exception {
        try (Ambiente a = new Ambiente()) {
            a.autoAck = false; a.responderInventarios = false;
            a.escrita.configurarR(4).get(); a.submeter();
            assertTrue(a.quatro.await(3, TimeUnit.SECONDS)); a.fila();
            a.ack("A"); a.ack("B"); a.fila();
            assertEquals(EntradaCatalogo.Estado.SELADO, a.escrita.catalogo().entrada(a.sealed.id()).estado());
            a.escrita.configurarR(2).get();
            assertEquals(EntradaCatalogo.Estado.DURAVEL, a.escrita.catalogo().entrada(a.sealed.id()).estado());
            assertTrue(Files.readString(pasta.resolve("eventos-lider.txt")).contains(";DURAVEL;" + a.sealed.id()));
        }
    }
    @Test void falhaDePersistenciaNaoPublicaNovoRNemEstadosEmMemoria() throws Exception {
        Catalog catalogo = new Catalog(pasta); String id = "a".repeat(64);
        catalogo.adicionar(new ChunkSelado(id, 1, 2, 4096)); catalogo.confirmar(id, "A"); catalogo.confirmar(id, "B");
        Files.delete(pasta.resolve("catalogo.txt")); Files.createDirectory(pasta.resolve("catalogo.txt"));
        Files.writeString(pasta.resolve("catalogo.txt/bloqueio"), "x");
        assertThrows(IOException.class, () -> catalogo.configurarR(4));
        assertEquals(3, catalogo.fatorReplicacao()); assertEquals(EntradaCatalogo.Estado.DURAVEL, catalogo.entrada(id).estado());
    }
}

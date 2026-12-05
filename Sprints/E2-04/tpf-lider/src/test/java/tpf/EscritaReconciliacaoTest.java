package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class EscritaReconciliacaoTest {
    @TempDir Path pasta;
    private static void esvaziar(EscritaReplicada escrita) throws Exception {
        escrita.aguardarFila().get(3, TimeUnit.SECONDS);
        escrita.aguardarFila().get(3, TimeUnit.SECONDS);
    }

    @Test void escritaReparacaoPorFetchEAckERegressoConvergemSemBloquearAFila() throws Exception {
        ChunkCrypto crypto = new ChunkCrypto(new byte[32]);
        Sealed s = crypto.seal(new byte[4096]);
        Path selados = Files.createDirectory(pasta.resolve("selados"));
        Base64.Encoder b = Base64.getEncoder();
        Files.write(selados.resolve(s.id() + ".bin"), s.ciphertext());
        Files.writeString(selados.resolve(s.id() + ".hdr"), "1;" + b.encodeToString(s.salt()) + ";" + b.encodeToString(s.nonce()));
        CountDownLatch reparacaoEnviada = new CountDownLatch(1);
        AtomicBoolean faseReparacao = new AtomicBoolean();
        try (EscritaReplicada escrita = new EscritaReplicada(pasta, crypto)) {
            for (String id : List.of("A", "B", "C", "D")) heartbeat(escrita, id);
            escrita.submeter(new ChunkSelado(s.id(), 1, 10, s.ciphertext().length));
            escrita.iniciar((topico, texto) -> {
                String replica = topico.substring("tpf-r-".length());
                MensagemWire m = Wire.decode(texto);
                switch (m.tipo()) {
                    case STORE -> {
                        assertEquals(6, m.campos().size());
                        assertEquals(b.encodeToString(s.ciphertext()), m.campos().get(5));
                        escrita.receber(new PubSubHub.Publicacao(replica, "ACK;" + replica + ";" + s.id() + ";" + s.id(), () -> true));
                        if (faseReparacao.get()) reparacaoEnviada.countDown();
                    }
                    case FETCH -> escrita.receber(new PubSubHub.Publicacao(replica,
                        "DATA;" + replica + ";" + m.campos().get(0) + ";" + s.id() + ";1;"
                        + b.encodeToString(s.salt()) + ";" + b.encodeToString(s.nonce()) + ";"
                        + b.encodeToString(s.ciphertext()), () -> true));
                    case POSSE_PEDIDO -> {
                        try {
                            MessageDigest hash = MessageDigest.getInstance("SHA-256");
                            hash.update(Base64.getDecoder().decode(m.campos().get(4)));
                            hash.update(s.ciphertext(), Integer.parseInt(m.campos().get(2)), Integer.parseInt(m.campos().get(3)));
                            escrita.receber(new PubSubHub.Publicacao(replica, "POSSE;" + replica + ";"
                                + m.campos().get(0) + ";" + java.util.HexFormat.of().formatHex(hash.digest()), () -> true));
                        } catch (Exception e) { throw new IllegalStateException(e); }
                    }
                    default -> { }
                }
                return true;
            });
            esvaziar(escrita);
            assertEquals(3, escrita.catalogo().copias(s.id()).size());
            assertEquals(EntradaCatalogo.Estado.DURAVEL, escrita.catalogo().entrada(s.id()).estado());
            assertEquals(8, Files.readAllLines(pasta.resolve("desafios.txt")).size());
            String morta = escrita.catalogo().copias(s.id()).stream().sorted().findFirst().orElseThrow();
            escrita.registry().atualizarEstados(Long.MAX_VALUE);
            for (String id : List.of("A", "B", "C", "D")) if (!id.equals(morta)) heartbeat(escrita, id);
            Files.delete(selados.resolve(s.id() + ".bin")); Files.delete(selados.resolve(s.id() + ".hdr"));
            faseReparacao.set(true);
            escrita.reconciler().ronda().get(3, TimeUnit.SECONDS);
            assertTrue(reparacaoEnviada.await(3, TimeUnit.SECONDS), "A reparacao por FETCH nao enviou STORE");
            esvaziar(escrita);
            assertEquals(3, escrita.catalogo().copiasNaoMortas(s.id(), escrita.registry()).size());
            assertEquals(4, escrita.catalogo().copias(s.id()).size());
            assertTrue(escrita.registry().snapshot().stream().allMatch(r -> r.reservados() == 0));
            String eventos = Files.readString(pasta.resolve("eventos-lider.txt"));
            assertTrue(eventos.contains(";REPARACAO;" + s.id() + ";"));
            assertFalse(eventos.contains(";REPARACAO;" + s.id() + ";lider;"));
            escrita.receber(new PubSubHub.Publicacao(morta, "INVENTARIO;" + morta + ";espontaneo;1;" + s.id(), () -> true));
            esvaziar(escrita);
            escrita.reconciler().ronda().get(3, TimeUnit.SECONDS);
            esvaziar(escrita);
            assertEquals(3, escrita.catalogo().copias(s.id()).size());
            assertFalse(escrita.catalogo().copias(s.id()).contains("B"));
        }
    }
    private static void heartbeat(EscritaReplicada escrita, String id) {
        long quota = id.equals("B") ? 2000000 : id.equals("A") ? 8000000 : id.equals("C") ? 4000000 : 6000000;
        escrita.registry().onHeartbeat(id, Wire.decode("HB;" + id + ";0;" + quota));
    }
}

package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RecoveryTotalTest {
    @TempDir Path dados;
    @Test void escolheManifestoValidoMaisRecenteEReconstroiLog() throws Exception {
        byte[] chave = new byte[32];
        Chunk chunk = new Chunk();
        chunk.adicionar(new Registo(1, 1, "1", "2", "texto durável"));
        Sealed sealed = new ChunkCrypto(chave).seal(chunk.selar(128));
        Chunk posterior = new Chunk();
        posterior.adicionar(new Registo(2, 2, "1", "2", "confirmado após o manifesto"));
        Sealed sealedPosterior = new ChunkCrypto(chave).seal(posterior.selar(128));
        Chunk semQuorum = new Chunk();
        semQuorum.adicionar(new Registo(3, 3, "1", "2", "sem quorum"));
        Sealed sealedSemQuorum = new ChunkCrypto(chave).seal(semQuorum.selar(128));
        Catalog original = new Catalog(Files.createDirectory(dados.resolve("original")));
        original.adicionar(new ChunkSelado(sealed.id(), 1, 1, sealed.ciphertext().length));
        original.confirmar(sealed.id(), "a"); original.confirmar(sealed.id(), "b");
        original.configurarR(2);
        Sealed manifesto = new ChunkCrypto(chave).seal(("3;2\n" +
                new String(original.paraManifesto(), StandardCharsets.UTF_8)).getBytes(StandardCharsets.UTF_8));
        Catalog restaurado = new Catalog(dados);
        ReplicaRegistry registry = new ReplicaRegistry(dados);
        registry.onHeartbeat("a", new MensagemWire(MensagemWire.Tipo.HB, List.of("a", "0", "100000", "3")));
        registry.onHeartbeat("b", new MensagemWire(MensagemWire.Tipo.HB, List.of("b", "0", "100000", "3")));
        Recovery recovery = new Recovery(dados, restaurado, registry, chave);
        AtomicReference<Recovery> ref = new AtomicReference<>(recovery);
        recovery.iniciar((topico, texto) -> {
            MensagemWire pedido = MensagemWire.decode(texto);
            switch (pedido.tipo()) {
                case MANIFESTO_Q -> ref.get().onManifesto("a", List.of("3", manifesto.id(), "1",
                        Base64.getEncoder().encodeToString(manifesto.salt()),
                        Base64.getEncoder().encodeToString(manifesto.nonce()),
                        Base64.getEncoder().encodeToString(manifesto.ciphertext())));
                case INVENTARIO_Q -> {
                    registry.onHeartbeat("a", new MensagemWire(MensagemWire.Tipo.HB, List.of("a", "0", "100000", "3")));
                    registry.onHeartbeat("b", new MensagemWire(MensagemWire.Tipo.HB, List.of("b", "0", "100000", "3")));
                    ref.get().onInventario("a", List.of("a", "pedido", "3",
                            sealed.id() + "," + sealedPosterior.id() + "," + sealedSemQuorum.id()));
                    ref.get().onInventario("b", List.of("b", "pedido", "2",
                            sealed.id() + "," + sealedPosterior.id()));
                }
                case FETCH -> {
                    Sealed pedidoSelado = pedido.campos().get(1).equals(sealed.id()) ? sealed : sealedPosterior;
                    ref.get().onData(topico.substring(6), List.of(topico.substring(6),
                            pedido.campos().get(0), pedidoSelado.id(), "1",
                            Base64.getEncoder().encodeToString(pedidoSelado.salt()),
                            Base64.getEncoder().encodeToString(pedidoSelado.nonce()),
                            Base64.getEncoder().encodeToString(pedidoSelado.ciphertext())));
                }
                default -> { }
            }
            return true;
        });
        assertEquals(3, recovery.recuperarTudo());
        assertEquals(2, Files.readAllLines(dados.resolve("registos.log")).size());
        assertTrue(Files.readString(dados.resolve("eventos-lider.txt")).contains(";RECUPERADO;1;2;2"));
        assertEquals(original.copias(sealed.id()), restaurado.copias(sealed.id()));
        assertEquals(original.copias(sealed.id()), restaurado.copias(sealedPosterior.id()));
        assertTrue(restaurado.copias(sealedSemQuorum.id()).isEmpty());
        assertEquals(2, restaurado.r());
        assertEquals(2, new Catalog(dados).r());
        try (EscritaReplicada reiniciado = new EscritaReplicada(dados)) {
            assertEquals(2, reiniciado.r());
        }
        assertTrue(Files.exists(dados.resolve("selados").resolve(sealed.id() + ".bin")));
        assertTrue(Files.readString(dados.resolve("eventos-lider.txt")).contains("RECUPERADO"));
    }
}

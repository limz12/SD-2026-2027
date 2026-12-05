package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DesafiosPosseTest {
    @TempDir Path pasta;
    @Test void preCalculaOitoDesafiosCorretosEConsomeUmaVezMesmoAposReinicio() throws Exception {
        byte[] dados = new byte[4096];
        for (int i = 0; i < dados.length; i++) dados[i] = (byte) i;
        Sealed sealed = new ChunkCrypto(new byte[32]).seal(dados);
        DesafiosPosse desafios = new DesafiosPosse(pasta);
        desafios.preparar(sealed);
        assertEquals(8, Files.readAllLines(pasta.resolve("desafios.txt")).size());
        Set<String> nonces = new HashSet<>();
        for (int i = 0; i < 8; i++) {
            desafios = new DesafiosPosse(pasta);
            DesafiosPosse.Desafio d = desafios.consumir(sealed.id());
            assertNotNull(d); assertTrue(nonces.add(d.nonce()));
            assertEquals(1024, d.comprimento());
            MessageDigest hash = MessageDigest.getInstance("SHA-256");
            hash.update(Base64.getDecoder().decode(d.nonce()));
            hash.update(sealed.ciphertext(), d.inicio(), d.comprimento());
            assertEquals(HexFormat.of().formatHex(hash.digest()), d.esperado());
        }
        desafios = new DesafiosPosse(pasta); desafios.preparar(sealed);
        assertFalse(desafios.temDisponiveis(sealed.id()));
        assertNull(desafios.consumir(sealed.id()));
        assertEquals(8, Files.readAllLines(pasta.resolve("desafios-usados.txt")).size());
    }

    @Test void consumoQueFalhaNoDiscoNaoEntregaDesafio() throws Exception {
        Sealed sealed = new ChunkCrypto(new byte[32]).seal(new byte[4096]);
        DesafiosPosse desafios = new DesafiosPosse(pasta); desafios.preparar(sealed);
        Files.createDirectory(pasta.resolve("desafios-usados.txt"));
        Files.writeString(pasta.resolve("desafios-usados.txt/bloqueio"), "x");
        assertThrows(java.io.IOException.class, () -> desafios.consumir(sealed.id()));
        assertTrue(desafios.temDisponiveis(sealed.id()));
    }
}

package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.security.GeneralSecurityException;
import java.util.List;
import org.junit.jupiter.api.Test;

class RecoveryTest {
    @Test
    void opensAuthenticatedChunkWithoutReadingLeaderSealedFiles() throws Exception {
        byte[] key = new byte[32];
        ChunkCrypto crypto = new ChunkCrypto(key);
        Chunk plain = new Chunk();
        plain.adicionar(new Registo(1, 100, "123", "456", "recuperar"));
        plain.adicionar(new Registo(2, 101, "123", "456", "dados"));
        Sealed sealed = crypto.seal(plain.selar(Wire.PAD_BYTES));
        ChunkSelado metadata = new ChunkSelado(sealed.id(), 1, 2, sealed.ciphertext().length);
        Recovery recovery = new Recovery(null, null, null, crypto, java.nio.file.Path.of("."));

        assertEquals(List.of(1L, 2L), recovery.abrirChunk(sealed, metadata).stream()
                .map(Registo::getLsn).toList());
    }

    @Test
    void rejectsModifiedCiphertextBeforeDecryption() throws Exception {
        ChunkCrypto crypto = new ChunkCrypto(new byte[32]);
        Chunk plain = new Chunk();
        plain.adicionar(new Registo(1, 100, "123", "456", "integridade"));
        Sealed original = crypto.seal(plain.selar(Wire.PAD_BYTES));
        byte[] modified = original.ciphertext();
        modified[0] ^= 1;
        Sealed adulterated = new Sealed(original.id(), original.keyVersion(),
                original.salt(), original.nonce(), modified);
        Recovery recovery = new Recovery(null, null, null, crypto, java.nio.file.Path.of("."));

        assertThrows(GeneralSecurityException.class, () -> recovery.abrirChunk(adulterated,
                new ChunkSelado(original.id(), 1, 1, modified.length)));
    }
}

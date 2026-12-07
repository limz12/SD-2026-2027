package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.net.ProtocolException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ArmazemReplicaTest {
    @TempDir Path pasta;
    private static String hash(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
    @Test void guardaFetchPosseEDelete() throws Exception {
        ArmazemReplica armazem = new ArmazemReplica(pasta, 1000);
        byte[] bin = "bytes cifrados de teste".getBytes();
        String id = hash(bin);
        String hdr = Base64.getEncoder().encodeToString("1;salt;nonce\n".getBytes());
        assertEquals(ArmazemReplica.Resultado.GUARDADO, armazem.guardar(id, hdr,
                Base64.getEncoder().encodeToString(bin)));
        assertEquals(ArmazemReplica.Resultado.EXISTENTE, armazem.guardar(id, hdr,
                Base64.getEncoder().encodeToString(bin)));
        assertEquals(bin.length, armazem.usados());
        assertEquals(List.of(id), armazem.inventario());
        MensagemWire data = armazem.dados("a", "pedido", id);
        assertEquals(MensagemWire.Tipo.DATA, data.tipo());
        assertEquals(id, data.campos().get(2));
        byte[] nonce = {1, 2, 3};
        byte[] prova = new byte[nonce.length + 5];
        System.arraycopy(nonce, 0, prova, 0, nonce.length);
        System.arraycopy(bin, 2, prova, nonce.length, 5);
        assertEquals(hash(prova), armazem.posse(id, 2, 5, nonce));
        assertTrue(armazem.remover(id));
        assertEquals(0, armazem.usados());
        assertNull(armazem.dados("a", "pedido", id));
    }
    @Test void rejeitaHashEQuota() throws Exception {
        ArmazemReplica armazem = new ArmazemReplica(pasta, 2);
        byte[] bin = {1, 2, 3};
        String codificado = Base64.getEncoder().encodeToString(bin);
        assertEquals(ArmazemReplica.Resultado.QUOTA, armazem.guardar(hash(bin), "aGRy", codificado));
        assertFalse(Files.exists(pasta.resolve(hash(bin) + ".bin")));
        ArmazemReplica maior = new ArmazemReplica(pasta, 100);
        assertThrows(java.io.IOException.class, () -> maior.guardar("a".repeat(64), "aGRy", codificado));
    }
    @Test void manifestoSoAceitaVersaoMaisAlta() throws Exception {
        ArmazemReplica armazem = new ArmazemReplica(pasta, 100);
        byte[] cifrado = {9, 8, 7};
        String dados = Base64.getEncoder().encodeToString(cifrado);
        MensagemWire v2 = new MensagemWire(MensagemWire.Tipo.MANIFESTO,
                List.of("2", hash(cifrado), "1", "c2FsdA==", "bm9uY2U=", dados));
        assertTrue(armazem.guardarManifesto(v2));
        assertFalse(armazem.guardarManifesto(v2));
        assertEquals(2, new ArmazemReplica(pasta, 100).versaoManifesto());
        assertEquals(v2, armazem.manifesto());
        MensagemWire falso = new MensagemWire(MensagemWire.Tipo.MANIFESTO,
                List.of("3", "a".repeat(64), "1", "c2FsdA==", "bm9uY2U=", dados));
        assertThrows(java.io.IOException.class, () -> armazem.guardarManifesto(falso));
    }
    @Test void wireFazRoundtripDosNovosPedidos() {
        for (MensagemWire.Tipo tipo : List.of(MensagemWire.Tipo.MANIFESTO_Q,
                MensagemWire.Tipo.INVENTARIO_Q, MensagemWire.Tipo.POSSE_Q)) {
            List<String> campos = tipo == MensagemWire.Tipo.POSSE_Q
                    ? List.of("p", "chunk", "0", "3", "bm9uY2U=") : List.of("p");
            MensagemWire mensagem = new MensagemWire(tipo, campos);
            assertEquals(mensagem, MensagemWire.decode(mensagem.encode()));
            assertTrue(mensagem.encode().contains("?"));
        }
    }
    @Test void posseRejeitaIntervalosInvalidos() throws Exception {
        ArmazemReplica armazem = new ArmazemReplica(pasta, 100);
        byte[] bin = {1, 2, 3};
        String id = hash(bin);
        armazem.guardar(id, Base64.getEncoder().encodeToString("1;s;n".getBytes()),
                Base64.getEncoder().encodeToString(bin));
        assertThrows(ProtocolException.class, () -> armazem.posse(id, -1, 1, new byte[]{1}));
        assertThrows(ProtocolException.class, () -> armazem.posse(id, 0, 0, new byte[]{1}));
        assertNull(armazem.posse(id, 3, 1, new byte[]{1}));
        assertNotNull(armazem.posse(id, 2, 1, new byte[]{1}));
    }
}

package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.util.Base64;
import java.util.List;
import org.junit.jupiter.api.Test;

class WireProtocolTest {
    private static final String HASH = "a".repeat(64);
    private static final String SALT = Base64.getEncoder().encodeToString(new byte[32]);
    private static final String NONCE = Base64.getEncoder().encodeToString(new byte[12]);
    private static final String PAYLOAD = Base64.getEncoder().encodeToString(new byte[16]);

    private static List<String> mensagens() {
        return List.of(
            "FETCH;p1;" + HASH,
            "DATA;A;p1;" + HASH + ";1;" + SALT + ";" + NONCE + ";" + PAYLOAD,
            "DELETE;" + HASH,
            "MANIFESTO;5;" + HASH + ";1;" + SALT + ";" + NONCE + ";" + PAYLOAD,
            "MANIFESTO?;p1", "INVENTARIO?;p1", "INVENTARIO;A;p1;0;",
            "INVENTARIO;A;p1;1;" + HASH,
            "POSSE?;p1;" + HASH + ";0;1024;" + NONCE,
            "POSSE;A;p1;" + HASH);
    }

    @Test void preservaFormatosDoEnunciadoIncluindoPedidosEInventarioVazio() {
        for (String texto : mensagens()) assertEquals(texto, Wire.decode(texto).encode());
        assertEquals("MANIFESTO?;p1", Wire.encode(MensagemWire.Tipo.MANIFESTO_PEDIDO, "p1"));
        assertEquals("POSSE?;p1;" + HASH + ";0;1024;" + NONCE,
            Wire.encode(MensagemWire.Tipo.POSSE_PEDIDO, "p1", HASH, "0", "1024", NONCE));
    }

    @Test void pubPreservaSeparadoresDaMensagemInterior() {
        for (String corpo : mensagens()) {
            String texto = "PUB;tpf-lider;" + corpo;
            assertEquals(corpo, Wire.decode(texto).campos().get(1));
            assertEquals(texto, Wire.decode(texto).encode());
        }
    }

    @Test void rejeitaFormatosIncoerentes() {
        for (String texto : List.of("FETCH;p1", "FETCH;p1;" + HASH + ";extra",
                "INVENTARIO;A;p1;1;", "INVENTARIO;A;p1;0;" + HASH,
                "INVENTARIO;A;p1;2;" + HASH + "," + HASH,
                "DELETE;../ficheiro", "MANIFESTO_PEDIDO;p1", "POSSE;A;p1;abc",
                "POSSE?;p1;" + HASH + ";-1;1024;" + NONCE,
                "POSSE?;p1;" + HASH + ";0;0;" + NONCE,
                "DATA;A;p1;" + HASH + ";1;invalido!;" + NONCE + ";" + PAYLOAD,
                "DATA;A;p1;" + HASH + ";1;" + SALT + ";AA==;" + PAYLOAD,
                "MANIFESTO;0;" + HASH + ";1;" + SALT + ";" + NONCE + ";" + PAYLOAD,
                "MANIFESTO?;p1\n", "FETCH")) {
            assertThrows(IllegalArgumentException.class, () -> Wire.decode(texto), texto);
        }
    }

    @Test void respostasNaoPodemUsurparIdentidade() {
        for (String texto : List.of("HB;A;0;8000000", "ACK;A;" + HASH + ";" + HASH,
                mensagens().get(1), "INVENTARIO;A;p1;0;", "POSSE;A;p1;" + HASH)) {
            MensagemWire mensagem = Wire.decode(texto);
            assertDoesNotThrow(() -> mensagem.validarPublicacaoReplica("A"));
            assertThrows(IllegalArgumentException.class, () -> mensagem.validarPublicacaoReplica("B"));
        }
        assertDoesNotThrow(() -> Wire.decode(mensagens().get(3)).validarPublicacaoReplica("A"));
        assertThrows(IllegalArgumentException.class,
            () -> Wire.decode("DELETE;" + HASH).validarPublicacaoReplica("A"));
    }

    @Test void novosCodecsNaoQuebramMensagensExistentes() {
        for (String texto : List.of("OLA;A", "HB;A;0;8000000", "STORE;" + HASH + ";aGRy;Ymlu"))
            assertEquals(texto, Wire.decode(texto).encode());
    }
}

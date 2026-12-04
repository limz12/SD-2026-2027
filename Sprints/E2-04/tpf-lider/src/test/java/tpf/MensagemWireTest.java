package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;

class MensagemWireTest {
    @Test
    void inventoryMayContainNoChunksInBothProtocolForms() {
        MensagemWire antiga = new MensagemWire(MensagemWire.Tipo.INVENTARIO, List.of("V", ""));
        MensagemWire atual = new MensagemWire(MensagemWire.Tipo.INVENTARIO,
                List.of("V", "liga", "0", ""));

        assertEquals(antiga, MensagemWire.decode(antiga.encode()));
        assertEquals(atual, MensagemWire.decode(atual.encode()));
    }
}

package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ReplicaRegistryHeartbeatTest {
    @TempDir Path pasta;

    @Test void heartbeatCompletoPreservaQuotaOcupacaoEManifesto() {
        ReplicaRegistry registry = new ReplicaRegistry(pasta, () -> 1000L);
        registry.onHeartbeat("A", Wire.decode("HB;A;123;8000000;4096;1;7"));
        ReplicaRegistry.Replica replica = registry.snapshot().get(0);
        assertEquals(8000000, replica.quota());
        assertEquals(4096, replica.usados());
        assertEquals(1, replica.nChunks());
        assertEquals(7, replica.versaoManifesto());
        assertEquals(123, replica.hb());
        assertEquals(HeartbeatMonitor.Estado.VIVA, replica.estado());
    }

    @Test void continuaAReceberHeartbeatLegadoERejeitaOutraIdentidade() {
        ReplicaRegistry registry = new ReplicaRegistry(pasta, () -> 1000L);
        registry.onHeartbeat("A", Wire.decode("HB;A;4096;8000000"));
        assertEquals(4096, registry.snapshot().get(0).usados());
        assertEquals(8000000, registry.snapshot().get(0).quota());
        assertThrows(IllegalArgumentException.class,
            () -> registry.onHeartbeat("B", Wire.decode("HB;A;123;8000000;4096;1;7")));
    }

    @Test void atrasoDoHeartbeatUsaInstantesDeEmissaoERececaoEAmostraMaisRecente() {
        ReplicaRegistry registry = new ReplicaRegistry(pasta, () -> 1000L);
        registry.onHeartbeat("A", Wire.decode("HB;A;980;8000000;0;0;0"), 1000);
        assertEquals(20, registry.snapshot().get(0).tempoRespostaMs());
        registry.onHeartbeat("A", Wire.decode("HB;A;995;8000000;0;0;0"), 1000);
        assertEquals(5, registry.snapshot().get(0).tempoRespostaMs());
        assertEquals(1000, registry.snapshot().get(0).ultimoHeartbeatNanos());
    }

    @Test void relogioIncompativelENoLegadoNaoSaoTratadosComoRespostaMaisRapida() {
        ReplicaRegistry registry = new ReplicaRegistry(pasta, () -> 1000L);
        registry.onHeartbeat("A", Wire.decode("HB;A;1001;8000000;0;0;0"), 1000);
        registry.onHeartbeat("B", Wire.decode("HB;B;0;8000000"));
        assertTrue(registry.snapshot().stream().allMatch(r -> r.tempoRespostaMs() == Long.MAX_VALUE));
    }
}

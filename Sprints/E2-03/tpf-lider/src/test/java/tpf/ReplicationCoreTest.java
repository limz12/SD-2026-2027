package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.Files;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;

class ReplicationCoreTest {
    @TempDir Path dados;

    @Test void placementDeterministicoEExclusoes() {
        var candidates = List.of(new Placement.Candidate("a", 1_000_000),
                new Placement.Candidate("b", 2_000_000), new Placement.Candidate("c", 500_000));
        var first = Placement.choose("chunk", 100, 3, candidates, Set.of());
        assertEquals(first, Placement.choose("chunk", 100, 3, candidates, Set.of()));
        assertEquals(3, first.size());
        assertEquals(2, Placement.choose("chunk", 100, 3, candidates, Set.of("a")).size());
        assertTrue(Placement.choose("chunk", 1_000_000, 3, candidates, Set.of()).size() < 3);
    }

    @Test void reservaAtomicaEConfirmacao() {
        var registry = new ReplicaRegistry(s -> { });
        registry.onHeartbeat("a", 0, 200_000, 1);
        assertEquals(List.of("a"), registry.reserveAndChoose("x", 100_000, 1, Set.of()));
        assertTrue(registry.reserveAndChoose("y", 100_000, 1, Set.of()).isEmpty());
        registry.confirmarReserva("a", 100_000);
        assertTrue(registry.reserveAndChoose("z", 100_000, 1, Set.of()).isEmpty());
        registry.atualizarEstados(1 + Wire.MORTA_MS);
        assertEquals(ReplicaRegistry.Estado.MORTA, registry.snapshot().get(0).estado);
    }

    @Test void suspeitaERegressoAVida() {
        var registry = new ReplicaRegistry(s -> { });
        registry.onHeartbeat("a", 10, 1000, 100);
        registry.atualizarEstados(100 + Wire.SUSPEITA_MS);
        assertEquals(ReplicaRegistry.Estado.SUSPEITA, registry.snapshot().get(0).estado);
        registry.onHeartbeat("a", 10, 1000, 101 + Wire.SUSPEITA_MS);
        assertEquals(ReplicaRegistry.Estado.VIVA, registry.snapshot().get(0).estado);
    }

    @Test void distribuicaoPonderada() {
        var candidates = List.of(new Placement.Candidate("a", 8_000_000),
                new Placement.Candidate("b", 2_000_000),
                new Placement.Candidate("c", 4_000_000),
                new Placement.Candidate("d", 6_000_000));
        int a = 0, b = 0;
        for (int i = 0; i < 10_000; i++) {
            String first = Placement.choose("chunk-" + i, 100, 1, candidates, Set.of()).get(0);
            if (first.equals("a")) a++;
            if (first.equals("b")) b++;
        }
        assertTrue(a > 3500 && a < 4500, "quota de 8 MB: " + a);
        assertTrue(b > 700 && b < 1300, "quota de 2 MB: " + b);
    }

    @Test void catalogoPersistenteEQuorum() throws Exception {
        Path file = dados.resolve("catalogo.txt");
        var catalog = new Catalog(file);
        String id = "a".repeat(64);
        catalog.adicionar(id, 1, 2, 100);
        assertEquals("SELADO", catalog.entradas().get(0).estado);
        catalog.confirmar(id, "a");
        assertEquals("SELADO", catalog.entradas().get(0).estado);
        catalog.confirmar(id, "b");
        assertEquals("DURAVEL", catalog.entradas().get(0).estado);
        assertEquals(Set.of("a", "b"), new Catalog(file).copias(id));
        assertTrue(Files.readString(file).contains("DURAVEL"));
    }
}

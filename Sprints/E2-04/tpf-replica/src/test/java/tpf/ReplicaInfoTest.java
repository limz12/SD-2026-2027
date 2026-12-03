package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ReplicaInfoTest {
    @TempDir Path pasta;

    @Test void persisteIdEQuotaEAtualizaNoProximoArranqueSemTemporarios() throws Exception {
        ReplicaService.guardarInfo(pasta, "A", 8000000);
        assertEquals("A;8000000\n", Files.readString(pasta.resolve("replica-info.txt")));
        ReplicaService.guardarInfo(pasta, "A", 0);
        assertEquals("A;0\n", Files.readString(pasta.resolve("replica-info.txt")));
        try (var paths = Files.list(pasta)) { assertEquals(1, paths.count()); }
        assertThrows(IllegalArgumentException.class, () -> ReplicaService.guardarInfo(pasta, "A", -1));
        assertEquals("A;0\n", Files.readString(pasta.resolve("replica-info.txt")));
    }
}

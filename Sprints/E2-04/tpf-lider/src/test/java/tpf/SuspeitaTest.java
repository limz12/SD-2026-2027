package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SuspeitaTest {
    @TempDir Path dados;
    @Test void suspeitaContaComoCopiaMortaNaoConta() throws Exception {
        AtomicLong relogio = new AtomicLong(1);
        ReplicaRegistry registry = new ReplicaRegistry(dados, relogio::get);
        Catalog catalogo = new Catalog(dados);
        String id = "a".repeat(64);
        catalogo.adicionar(new ChunkSelado(id, 1, 1, 100));
        catalogo.confirmar(id, "a");
        registry.onHeartbeat("a", new MensagemWire(MensagemWire.Tipo.HB,
                List.of("a", "100", "1000000", "0")));
        relogio.addAndGet(TimeUnit.MILLISECONDS.toNanos(Wire.SUSPEITA_MS));
        assertEquals(Set.of("a"), catalogo.copiasNaoMortas(id, registry));
        relogio.addAndGet(TimeUnit.MILLISECONDS.toNanos(Wire.MORTA_MS - Wire.SUSPEITA_MS));
        assertTrue(catalogo.copiasNaoMortas(id, registry).isEmpty());
    }
}

package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ArquivoCheckTest {
    @TempDir Path raiz;
    @Test void seisSecoesETextoEmClaro() throws Exception {
        Path lider = Files.createDirectory(raiz.resolve("lider"));
        Path replica = Files.createDirectory(raiz.resolve("dados-a"));
        Registo registo = new Registo(1, 1, "1", "2", "ABCDEFGHIJK");
        Files.writeString(lider.resolve("registos.log"), registo.toLine() + "\n");
        Files.writeString(lider.resolve("referencia.log"), registo.toLine() + "\n");
        Files.writeString(replica.resolve("quota.txt"), "1000");
        String relatorio = ArquivoCheck.analisar(lider, List.of(replica), null);
        for (int i = 1; i <= 6; i++) assertTrue(relatorio.contains(i + ". "));
        assertTrue(relatorio.contains("ocorrências de texto em claro=0"));
        Files.writeString(replica.resolve("indevido.txt"), "ABCDEFGHIJK");
        assertFalse(ArquivoCheck.analisar(lider, List.of(replica), null)
                .contains("ocorrências de texto em claro=0"));
    }

    @Test void usaROndeFoiConfigurado() throws Exception {
        Path lider = Files.createDirectory(raiz.resolve("lider"));
        Path a = Files.createDirectory(raiz.resolve("dados-a"));
        Path b = Files.createDirectory(raiz.resolve("dados-b"));
        Catalog catalogo = new Catalog(lider);
        catalogo.configurarR(2);
        String id = "a".repeat(64);
        catalogo.adicionar(new ChunkSelado(id, 1, 1, 3));
        catalogo.confirmar(id, "a"); catalogo.confirmar(id, "b");
        Files.write(a.resolve(id + ".bin"), new byte[]{1, 2, 3});
        Files.write(b.resolve(id + ".bin"), new byte[]{1, 2, 3});
        assertTrue(ArquivoCheck.analisar(lider, List.of(a, b), null)
                .contains("menos=0 exatamente=1 mais=0"));
    }
}

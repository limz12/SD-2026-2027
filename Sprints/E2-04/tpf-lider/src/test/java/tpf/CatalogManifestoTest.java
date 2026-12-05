package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CatalogManifestoTest {
    @TempDir Path pasta;
    private static final String C1 = "a".repeat(64);
    private static final String C2 = "b".repeat(64);
    private static final String C3 = "c".repeat(64);
    private static ChunkCrypto crypto() { return new ChunkCrypto(new byte[32]); }
    private Catalog catalogo() throws IOException {
        Catalog catalogo = new Catalog(pasta);
        catalogo.adicionar(new ChunkSelado(C1, 1, 10, 4096));
        catalogo.confirmar(C1, "B");
        catalogo.confirmar(C1, "A");
        return catalogo;
    }
    private static byte[] utf8(String texto) { return texto.getBytes(StandardCharsets.UTF_8); }

    @Test void serializaCatalogoCompletoDeFormaDeterministicaEReconstroiNoDisco() throws Exception {
        Catalog origem = catalogo();
        origem.adicionar(new ChunkSelado(C2, 11, 20, 8192));
        assertEquals("TPF-MANIFESTO;1;0\n" + C1 + ";1;10;4096;A,B;DURAVEL\n"
            + C2 + ";11;20;8192;;SELADO\n", new String(origem.paraManifesto(), StandardCharsets.UTF_8));
        Path destino = Files.createDirectory(pasta.resolve("destino"));
        Catalog restaurado = new Catalog(destino);
        restaurado.deManifesto(origem.paraManifesto());
        assertEquals(origem.snapshot(), restaurado.snapshot());
        assertEquals(origem.snapshot(), new Catalog(destino).snapshot());
        assertArrayEquals(origem.paraManifesto(), restaurado.paraManifesto());
        assertThrows(UnsupportedOperationException.class, () -> restaurado.copias(C1).add("X"));
        assertThrows(UnsupportedOperationException.class, () -> restaurado.snapshot().clear());
    }

    @Test void adicionarERemoverReplicasSaoPersistentesEIdempotentes() throws Exception {
        Catalog catalogo = catalogo();
        long revisao = catalogo.revisao();
        catalogo.adicionarReplica(C1, "A");
        assertEquals(revisao, catalogo.revisao());
        catalogo.adicionarReplica(C1, "C");
        catalogo.removerReplica(C1, "B");
        assertEquals(Set.of("A", "C"), new Catalog(pasta).copias(C1));
        assertEquals(EntradaCatalogo.Estado.DURAVEL, catalogo.snapshot().get(0).estado());
        catalogo.removerReplica(C1, "C");
        assertEquals(EntradaCatalogo.Estado.SELADO, new Catalog(pasta).snapshot().get(0).estado());
        revisao = catalogo.revisao();
        catalogo.removerReplica(C1, "C");
        assertEquals(revisao, catalogo.revisao());
        assertThrows(IOException.class, () -> catalogo.removerReplica(C2, "A"));
        assertThrows(IllegalArgumentException.class, () -> catalogo.adicionarReplica(C1, "A,B"));
    }

    @Test void consultaIncluiChunksQueSeSobrepoemAosLimitesDoIntervalo() throws Exception {
        Catalog catalogo = catalogo();
        catalogo.adicionar(new ChunkSelado(C3, 21, 30, 4096));
        catalogo.adicionar(new ChunkSelado(C2, 11, 20, 4096));
        assertEquals(List.of(C1, C2), catalogo.chunksEntre(10, 11).stream().map(e -> e.chunk().id()).toList());
        assertEquals(List.of(C2), catalogo.chunksEntre(12, 19).stream().map(e -> e.chunk().id()).toList());
        assertTrue(catalogo.chunksEntre(31, 40).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> catalogo.chunksEntre(0, 10));
        assertThrows(IllegalArgumentException.class, () -> catalogo.chunksEntre(10, 1));
    }

    @Test void copiasSuspeitasContamEMortasOuDesconhecidasNaoContam() throws Exception {
        Catalog catalogo = catalogo();
        catalogo.adicionarReplica(C1, "C");
        AtomicLong agora = new AtomicLong();
        ReplicaRegistry registry = new ReplicaRegistry(pasta, agora::get);
        registry.onHeartbeat("A", Wire.decode("HB;A;0;8000000"));
        registry.onHeartbeat("B", Wire.decode("HB;B;0;8000000"));
        agora.set(TimeUnit.MILLISECONDS.toNanos(Wire.SUSPEITA_MS));
        assertEquals(Set.of("A", "B"), catalogo.copiasNaoMortas(C1, registry));
        agora.set(TimeUnit.MILLISECONDS.toNanos(Wire.MORTA_MS));
        registry.onHeartbeat("B", Wire.decode("HB;B;0;8000000"));
        assertEquals(Set.of("B"), catalogo.copiasNaoMortas(C1, registry));
    }

    @Test void cifraManifestoEContinuaVersaoAposReinicio() throws Exception {
        Catalog catalogo = catalogo();
        MensagemWire primeiro = catalogo.criarManifesto(crypto());
        assertEquals("1", primeiro.campos().get(0));
        assertEquals(primeiro.campos().get(1), ChunkCrypto.hash(java.util.Base64.getDecoder().decode(primeiro.campos().get(5))));
        byte[] aberto = Catalog.abrirManifesto(primeiro, crypto());
        assertArrayEquals(catalogo.paraManifesto(), aberto);
        assertEquals("1\n", Files.readString(pasta.resolve("manifesto-versao.txt")));
        Catalog reiniciado = new Catalog(pasta);
        assertEquals(1, reiniciado.versaoManifesto());
        assertEquals("2", reiniciado.criarManifesto(crypto()).campos().get(0));
    }

    @Test void recuperacaoTotalContinuaAcimaDaMaiorVersaoRecuperada() throws Exception {
        Catalog origem = catalogo();
        MensagemWire manifesto = null;
        for (int i = 0; i < 5; i++) manifesto = origem.criarManifesto(crypto());
        Path destino = Files.createDirectory(pasta.resolve("destino"));
        Catalog recuperado = new Catalog(destino);
        recuperado.deManifesto(Catalog.abrirManifesto(manifesto, crypto()));
        assertEquals(5, new Catalog(destino).versaoManifesto());
        assertEquals(origem.snapshot(), recuperado.snapshot());
        assertEquals("6", recuperado.criarManifesto(crypto()).campos().get(0));
    }

    @Test void restaurarSnapshotAntigoNaoFazRegredirContadorDeVersoes() throws Exception {
        Catalog catalogo = catalogo();
        byte[] antigo = Catalog.abrirManifesto(catalogo.criarManifesto(crypto()), crypto());
        catalogo.criarManifesto(crypto());
        catalogo.deManifesto(antigo);
        assertEquals(2, new Catalog(pasta).versaoManifesto());
        assertEquals("3", catalogo.criarManifesto(crypto()).campos().get(0));
    }

    @Test void rejeitaVersaoExternaAdulteradaHashInvalidoEChaveErrada() throws Exception {
        Catalog catalogo = catalogo();
        MensagemWire manifesto = catalogo.criarManifesto(crypto());
        List<String> campos = new ArrayList<>(manifesto.campos());
        campos.set(0, "99");
        MensagemWire falsaVersao = new MensagemWire(MensagemWire.Tipo.MANIFESTO, campos);
        assertThrows(GeneralSecurityException.class, () -> Catalog.abrirManifesto(falsaVersao, crypto()));
        campos = new ArrayList<>(manifesto.campos());
        campos.set(1, C3);
        MensagemWire falsoHash = new MensagemWire(MensagemWire.Tipo.MANIFESTO, campos);
        assertThrows(GeneralSecurityException.class, () -> Catalog.abrirManifesto(falsoHash, crypto()));
        byte[] outraChave = new byte[32]; outraChave[0] = 1;
        assertThrows(GeneralSecurityException.class,
            () -> Catalog.abrirManifesto(manifesto, new ChunkCrypto(outraChave)));
    }

    @Test void manifestoInvalidoNaoAlteraCatalogoNemVersao() throws Exception {
        Catalog catalogo = catalogo();
        List<EntradaCatalogo> antes = catalogo.snapshot();
        byte[] ficheiroAntes = Files.readAllBytes(pasta.resolve("catalogo.txt"));
        String linha = C1 + ";1;10;4096;A,B;DURAVEL\n";
        for (String texto : List.of("formato errado", "TPF-MANIFESTO;2;1\n", "TPF-MANIFESTO;1;-1\n",
                "TPF-MANIFESTO;1;5\n" + linha + linha,
                "TPF-MANIFESTO;1;5\n" + C1 + ";1;10;4096;A,A;DURAVEL\n",
                "TPF-MANIFESTO;1;5\n" + linha + C2 + ";8;15;4096;;SELADO\n",
                "TPF-MANIFESTO;1;5\n" + linha + "\n")) {
            assertThrows(IOException.class, () -> catalogo.deManifesto(utf8(texto)), texto);
        }
        assertThrows(IOException.class, () -> catalogo.deManifesto(new byte[] { (byte) 0xff }));
        assertEquals(antes, catalogo.snapshot());
        assertEquals(0, catalogo.versaoManifesto());
        assertArrayEquals(ficheiroAntes, Files.readAllBytes(pasta.resolve("catalogo.txt")));
    }

    @Test void falhaDeEscritaDoCatalogoNaoPublicaAckEmMemoria() throws Exception {
        Catalog catalogo = catalogo();
        long revisao = catalogo.revisao();
        Files.delete(pasta.resolve("catalogo.txt"));
        Files.createDirectory(pasta.resolve("catalogo.txt"));
        Files.writeString(pasta.resolve("catalogo.txt/bloqueio"), "x");
        assertThrows(IOException.class, () -> catalogo.confirmar(C1, "C"));
        assertEquals(Set.of("A", "B"), catalogo.copias(C1));
        assertEquals(revisao, catalogo.revisao());
        try (var ficheiros = Files.list(pasta)) {
            assertFalse(ficheiros.anyMatch(f -> f.toString().endsWith(".tmp")));
        }
    }

    @Test void falhaAoPersistirVersaoNaoDevolveManifestoNemAvancaContador() throws Exception {
        Catalog catalogo = catalogo();
        Files.createDirectory(pasta.resolve("manifesto-versao.txt"));
        Files.writeString(pasta.resolve("manifesto-versao.txt/bloqueio"), "x");
        assertThrows(IOException.class, () -> catalogo.criarManifesto(crypto()));
        assertEquals(0, catalogo.versaoManifesto());
    }

    @Test void versaoPersistidaCorrompidaEOverflowSaoRejeitados() throws Exception {
        Files.writeString(pasta.resolve("manifesto-versao.txt"), "invalida\n");
        assertThrows(IOException.class, () -> new Catalog(pasta));
        Files.writeString(pasta.resolve("manifesto-versao.txt"), Long.MAX_VALUE + "\n");
        Catalog catalogo = new Catalog(pasta);
        assertThrows(IOException.class, () -> catalogo.criarManifesto(crypto()));
        assertEquals(Long.MAX_VALUE, catalogo.versaoManifesto());
    }

    @Test void snapshotVazioTambemPodeSerCifradoERecuperado() throws Exception {
        Catalog catalogo = new Catalog(pasta);
        byte[] dados = Catalog.abrirManifesto(catalogo.criarManifesto(crypto()), crypto());
        assertEquals("TPF-MANIFESTO;1;1\n", new String(dados, StandardCharsets.UTF_8));
        catalogo.deManifesto(dados);
        assertTrue(new Catalog(pasta).snapshot().isEmpty());
    }

    @Test void acksConcorrentesNaoSePerdemESnapshotsConservamEstadoCoerente() throws Exception {
        Catalog catalogo = new Catalog(pasta);
        catalogo.adicionar(new ChunkSelado(C1, 1, 10, 4096));
        var executor = Executors.newFixedThreadPool(3);
        CountDownLatch inicio = new CountDownLatch(1);
        try {
            var a = executor.submit(() -> { inicio.await(); for (int i = 0; i < 8; i++) catalogo.confirmar(C1, "A" + i); return null; });
            var b = executor.submit(() -> { inicio.await(); for (int i = 0; i < 8; i++) catalogo.confirmar(C1, "B" + i); return null; });
            var leitor = executor.submit(() -> {
                inicio.await();
                for (int i = 0; i < 32; i++) {
                    EntradaCatalogo entrada = catalogo.snapshot().get(0);
                    assertEquals(entrada.replicas().size() >= Wire.acksParaDuravel(), entrada.estado() == EntradaCatalogo.Estado.DURAVEL);
                    Catalog.abrirManifesto(catalogo.criarManifesto(crypto()), crypto());
                }
                return null;
            });
            inicio.countDown();
            a.get(10, TimeUnit.SECONDS); b.get(10, TimeUnit.SECONDS); leitor.get(10, TimeUnit.SECONDS);
            assertEquals(16, catalogo.copias(C1).size());
            assertEquals(catalogo.snapshot(), new Catalog(pasta).snapshot());
        } finally { executor.shutdownNow(); }
    }
}

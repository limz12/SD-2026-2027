package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RecoveryTotalTest {
    @TempDir Path pasta;
    final class Ambiente implements AutoCloseable {
        final Path origem = Files.createDirectory(pasta.resolve("origem"));
        final Path lider = Files.createDirectory(pasta.resolve("lider"));
        final ChunkCrypto crypto = new ChunkCrypto(new byte[32]);
        final Catalog catalogoOrigem = new Catalog(origem);
        final Catalog catalogo;
        final ReplicaRegistry registry;
        final DesafiosPosse desafios;
        final PedidosChunk pedidos;
        final Recovery recovery;
        final Reconciler reconciler;
        final Map<String, List<MensagemWire>> manifestos = new HashMap<>();
        final Map<String, Set<String>> inventarios = new HashMap<>();
        final Map<String, Sealed> fontes = new HashMap<>();
        final List<String> envios = new CopyOnWriteArrayList<>();
        final List<String> eventos = new CopyOnWriteArrayList<>();
        final ScheduledExecutorService atrasos = Executors.newSingleThreadScheduledExecutor();
        MensagemWire manifestoAtrasado;
        Runnable antesDoData = () -> {};
        Ambiente() throws Exception {
            Files.write(lider.resolve("master.key"), new byte[32]);
            Files.writeString(lider.resolve("replicas.txt"), "registo preservado para os testes de protocolo");
            try (var ficheiros = Files.list(lider)) { assertEquals(2, ficheiros.count()); }
            catalogo = new Catalog(lider); registry = new ReplicaRegistry(lider);
            desafios = new DesafiosPosse(lider);
            pedidos = new PedidosChunk(this::enviar, (t,d) -> eventos.add(t + ";" + d), 60);
            recovery = new Recovery(catalogo, registry, pedidos, crypto, (t,d) -> eventos.add(t + ";" + d));
            reconciler = new Reconciler(lider, catalogo, registry, crypto, desafios, pedidos,
                (e,s,o) -> CompletableFuture.completedFuture(false), id -> false,
                this::enviar, (t,d) -> eventos.add(t + ";" + d));
            recovery.prepararRecuperacaoTotal(new Recovery.ConfiguracaoTotal(lider, Set.of("A", "B", "C"),
                this::enviar, desafios, reconciler::onInventario, 100, 40));
        }
        Sealed chunk(long de, long ate, String... replicas) throws Exception {
            Chunk c = new Chunk();
            for (int i = 0; i < ate - de + 1; i++) c.adicionar(new Registo(de + i, 123, "1", "2", "registo-" + (de + i)));
            Sealed s = crypto.seal(c.selar(4096));
            catalogoOrigem.adicionar(new ChunkSelado(s.id(), de, ate, s.ciphertext().length));
            for (String id : replicas) { catalogoOrigem.confirmar(s.id(), id); fontes.put(id + ";" + s.id(), s); }
            return s;
        }
        void inventario(String replica, String... ids) { inventarios.put(replica, Set.of(ids)); }
        boolean enviar(String topico, String texto) {
            envios.add(topico + "|" + texto);
            MensagemWire m = Wire.decode(texto);
            try {
                switch (m.tipo()) {
                    case MANIFESTO_PEDIDO -> {
                        for (var entry : new ArrayList<>(manifestos.entrySet()))
                            for (MensagemWire manifesto : entry.getValue()) recovery.onManifesto(entry.getKey(), manifesto);
                        if (manifestoAtrasado != null) {
                            MensagemWire atrasado = manifestoAtrasado; manifestoAtrasado = null;
                            atrasos.schedule(() -> recovery.onManifesto("C", atrasado), 30, TimeUnit.MILLISECONDS);
                        }
                    }
                    case INVENTARIO_PEDIDO -> {
                        for (var entry : new ArrayList<>(inventarios.entrySet())) {
                            List<String> ids = entry.getValue().stream().sorted().toList();
                            recovery.onInventarioTotal(entry.getKey(), Wire.decode("INVENTARIO;" + entry.getKey()
                                + ";" + m.campos().get(0) + ";" + ids.size() + ";" + String.join(",", ids)));
                        }
                    }
                    case FETCH -> {
                        String replica = topico.substring("tpf-r-".length());
                        Sealed s = fontes.get(replica + ";" + m.campos().get(1));
                        if (s != null) {
                            antesDoData.run();
                            Base64.Encoder b = Base64.getEncoder();
                            pedidos.onData(replica, Wire.decode(Wire.encode(MensagemWire.Tipo.DATA, replica,
                                m.campos().get(0), s.id(), "1", b.encodeToString(s.salt()), b.encodeToString(s.nonce()), b.encodeToString(s.ciphertext()))));
                        }
                    }
                    default -> { }
                }
            } catch (IOException e) { throw new java.io.UncheckedIOException(e); }
            return true;
        }
        void padrao(Sealed s, MensagemWire manifesto) {
            manifestos.put("A", List.of(manifesto));
            inventario("A", s.id()); inventario("B", s.id()); inventario("C");
        }
        @Override public void close() throws Exception {
            atrasos.shutdownNow(); recovery.close(); reconciler.close(); pedidos.close();
        }
    }

    @Test void escolheMaiorVersaoAutenticaIgnoraAntigaEForjadaEReconstruiLog() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed primeiro = a.chunk(1, 3, "A", "B");
            MensagemWire antigo = a.catalogoOrigem.criarManifesto(a.crypto);
            Sealed segundo = a.chunk(4, 6, "A", "B");
            MensagemWire recente = a.catalogoOrigem.criarManifesto(a.crypto);
            List<String> forjados = new ArrayList<>(recente.campos()); forjados.set(0, "99");
            a.manifestos.put("A", List.of(antigo)); a.manifestos.put("B", List.of(recente));
            a.manifestos.put("C", List.of(new MensagemWire(MensagemWire.Tipo.MANIFESTO, forjados)));
            a.inventario("A", primeiro.id(), segundo.id()); a.inventario("B", primeiro.id(), segundo.id()); a.inventario("C");
            Recovery.ResultadoTotal resultado = a.recovery.recuperarTudo();
            assertEquals(2, resultado.versaoManifesto()); assertEquals(6, resultado.ultimoLsn());
            assertEquals(2, new Catalog(a.lider).snapshot().size());
            assertEquals("3", a.catalogo.criarManifesto(a.crypto).campos().get(0));
            assertTrue(a.eventos.contains("MANIFESTO-IGNORADO;1;A"));
            assertTrue(a.eventos.stream().anyMatch(e -> e.startsWith("INTEGRIDADE;")));
            assertFalse(Files.exists(a.lider.resolve("recuperacao-total.pending")));
            assertTrue(Files.readString(a.lider.resolve("eventos-lider.txt")).contains(";RECUPERADO;1;6;6"));
            try (RegistoLog log = new RegistoLog(a.lider.resolve("registos.log"))) {
                assertEquals(6, log.lerTodos().size());
                assertEquals(7, log.registar("1", "2", "apos recuperacao").getLsn());
            }
        }
    }

    @Test void recolheDuranteTodaAJanelaEmVezDeAceitarAPrimeiraResposta() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, 3, "A", "B");
            MensagemWire antigo = a.catalogoOrigem.criarManifesto(a.crypto);
            MensagemWire novo = a.catalogoOrigem.criarManifesto(a.crypto);
            a.padrao(s, antigo); a.manifestoAtrasado = novo;
            assertEquals(2, a.recovery.recuperarTudo().versaoManifesto());
        }
    }

    @Test void inventarioAntesDoManifestoFicaRetidoSemDeleteDestrutivo() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, 3, "A", "B"); a.padrao(s, a.catalogoOrigem.criarManifesto(a.crypto));
            a.recovery.onInventarioTotal("A", Wire.decode("INVENTARIO;A;espontaneo;1;" + s.id()));
            assertTrue(a.catalogo.snapshot().isEmpty());
            assertFalse(a.envios.stream().anyMatch(e -> e.contains("DELETE;")));
            a.recovery.recuperarTudo();
            assertTrue(a.catalogo.copias(s.id()).contains("A"));
        }
    }

    @Test void inventarioCorrigeCopiasPosterioresAoManifestoEApagaDesconhecidos() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, 3, "A", "B");
            a.padrao(s, a.catalogoOrigem.criarManifesto(a.crypto));
            a.inventario("A"); a.inventario("B", s.id()); a.inventario("C", s.id(), "f".repeat(64));
            a.fontes.put("C;" + s.id(), s);
            a.recovery.recuperarTudo();
            assertEquals(Set.of("B", "C"), a.catalogo.copias(s.id()));
            assertTrue(a.envios.stream().anyMatch(e -> e.equals("tpf-r-C|DELETE;" + "f".repeat(64))));
        }
    }

    @Test void semManifestoValidoMantemLogAnteriorEMarcadorParaNovaTentativa() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Files.writeString(a.lider.resolve("registos.log"), "anterior");
            assertThrows(IOException.class, a.recovery::recuperarTudo);
            assertEquals("anterior", Files.readString(a.lider.resolve("registos.log")));
            assertFalse(Files.exists(a.lider.resolve("catalogo.txt")));
            assertTrue(LeaderBot.precisaRecuperacaoTotal(a.lider));
            assertFalse(a.envios.stream().anyMatch(e -> e.contains("DELETE;")));
        }
    }

    @Test void manifestoAutenticadoComFormatoInvalidoEIgnoradoSeHouverOutroValido() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, 3, "A", "B"); a.padrao(s, a.catalogoOrigem.criarManifesto(a.crypto));
            Sealed invalido = a.crypto.seal("formato invalido".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            Base64.Encoder b = Base64.getEncoder();
            a.manifestos.put("C", List.of(Wire.decode(Wire.encode(MensagemWire.Tipo.MANIFESTO, "20", invalido.id(), "1",
                b.encodeToString(invalido.salt()), b.encodeToString(invalido.nonce()), b.encodeToString(invalido.ciphertext())))));
            assertEquals(1, a.recovery.recuperarTudo().versaoManifesto());
        }
    }

    @Test void faltaDeChunkDuravelNaoProduzLogDeSucessoEConservaMarcador() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, 3, "A", "B"); a.padrao(s, a.catalogoOrigem.criarManifesto(a.crypto)); a.fontes.clear();
            Files.writeString(a.lider.resolve("registos.log"), "anterior");
            assertThrows(Recovery.RecuperacaoIncompletaException.class, a.recovery::recuperarTudo);
            assertEquals("anterior", Files.readString(a.lider.resolve("registos.log")));
            assertTrue(Files.exists(a.lider.resolve("recuperacao-total.pending")));
            assertFalse(Files.readString(a.lider.resolve("eventos-lider.txt")).contains(";RECUPERADO;"));
        }
    }

    @Test void sufixoSemDurabilidadeESemCopiaPodePerderSeSemRenumerar() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed valido = a.chunk(1, 3, "A", "B"); Sealed naoDuravel = a.chunk(4, 5, "A");
            a.padrao(valido, a.catalogoOrigem.criarManifesto(a.crypto));
            a.inventario("A", valido.id(), naoDuravel.id()); a.fontes.remove("A;" + naoDuravel.id());
            Recovery.ResultadoTotal resultado = a.recovery.recuperarTudo();
            assertEquals(3, resultado.ultimoLsn());
            assertEquals(List.of(new Recovery.Intervalo(4, 5)), resultado.perdidosNaoDuraveis());
            assertNull(a.catalogo.entrada(naoDuravel.id()));
        }
    }

    @Test void falhaEntrePublicacoesAtomicasMantemMarcadorParaRepetirArranque() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, 3, "A", "B"); a.padrao(s, a.catalogoOrigem.criarManifesto(a.crypto));
            a.antesDoData = () -> {
                try {
                    Path cat = a.lider.resolve("catalogo.txt");
                    if (!Files.isDirectory(cat)) {
                        Files.delete(cat); Files.createDirectory(cat); Files.writeString(cat.resolve("bloqueio"), "x");
                    }
                } catch (IOException e) { throw new java.io.UncheckedIOException(e); }
            };
            assertThrows(IOException.class, a.recovery::recuperarTudo);
            assertTrue(Files.exists(a.lider.resolve("registos.log")));
            assertTrue(LeaderBot.precisaRecuperacaoTotal(a.lider));
        }
    }

    @Test void marcadorRetomaMesmoComCatalogoJaExistenteEManifestoVazioTambemRecupera() throws Exception {
        try (Ambiente a = new Ambiente()) {
            a.catalogo.gravarAtomico(); Files.writeString(a.lider.resolve("recuperacao-total.pending"), "interrompida");
            a.manifestos.put("A", List.of(a.catalogoOrigem.criarManifesto(a.crypto)));
            a.inventario("A"); a.inventario("B"); a.inventario("C");
            assertTrue(LeaderBot.precisaRecuperacaoTotal(a.lider));
            assertEquals(0, a.recovery.recuperarTudo().ultimoLsn());
            assertEquals("", Files.readString(a.lider.resolve("registos.log")));
            assertFalse(LeaderBot.precisaRecuperacaoTotal(a.lider));
        }
    }
}

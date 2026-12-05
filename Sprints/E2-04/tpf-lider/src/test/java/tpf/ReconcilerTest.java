package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ReconcilerTest {
    @TempDir Path pasta;
    record Envio(String replica, MensagemWire mensagem) { }
    record Reparacao(String chunk, Sealed dados, String origem) { }

    final class Ambiente implements AutoCloseable {
        final Catalog catalogo = new Catalog(pasta);
        final AtomicLong agora = new AtomicLong();
        final ReplicaRegistry registry = new ReplicaRegistry(pasta, agora::get);
        final ChunkCrypto crypto = new ChunkCrypto(new byte[32]);
        final DesafiosPosse desafios = new DesafiosPosse(pasta);
        final Map<String, Sealed> chunks = new ConcurrentHashMap<>();
        final Map<String, byte[]> fontes = new ConcurrentHashMap<>();
        final List<Envio> envios = new CopyOnWriteArrayList<>();
        final LinkedBlockingQueue<Reparacao> reparacoes = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<String> eventos = new LinkedBlockingQueue<>();
        final PedidosChunk pedidos;
        final Reconciler reconciler;
        Ambiente() throws Exception { this(5000); }
        Ambiente(long timeout) throws Exception {
            Files.createDirectories(pasta.resolve("selados"));
            pedidos = new PedidosChunk(this::enviar, (t,d) -> eventos.add(t + ";" + d), 200);
            reconciler = new Reconciler(pasta, catalogo, registry, crypto, desafios, pedidos,
                (e,s,o) -> { reparacoes.add(new Reparacao(e.chunk().id(), s, o)); return CompletableFuture.completedFuture(true); },
                id -> false, this::enviar, (t,d) -> eventos.add(t + ";" + d), agora::get, timeout);
            vivas();
        }
        void viva(String id) { registry.onHeartbeat(id, Wire.decode("HB;" + id + ";0;" + quota(id))); }
        long quota(String id) { return switch (id) { case "A" -> 8000000; case "B" -> 2000000; case "C" -> 4000000; default -> 6000000; }; }
        void vivas() { for (String id : List.of("A", "B", "C", "D")) viva(id); }
        Sealed chunk(long de, boolean local, String... replicas) throws Exception {
            Sealed s = crypto.seal(new byte[4096]); chunks.put(s.id(), s);
            catalogo.adicionar(new ChunkSelado(s.id(), de, de + 9, s.ciphertext().length));
            for (String id : replicas) catalogo.confirmar(s.id(), id);
            if (local) {
                Files.write(pasta.resolve("selados/" + s.id() + ".bin"), s.ciphertext());
                Files.writeString(pasta.resolve("selados/" + s.id() + ".hdr"), "1;"
                    + Base64.getEncoder().encodeToString(s.salt()) + ";" + Base64.getEncoder().encodeToString(s.nonce()));
            }
            return s;
        }
        boolean enviar(String topico, String texto) {
            MensagemWire m = Wire.decode(texto);
            String replica = topico.substring("tpf-r-".length());
            envios.add(new Envio(replica, m));
            if (m.tipo() == MensagemWire.Tipo.FETCH) {
                String chunk = m.campos().get(1);
                byte[] bytes = fontes.get(replica + ";" + chunk);
                if (bytes != null) {
                    Sealed s = chunks.get(chunk);
                    Base64.Encoder b = Base64.getEncoder();
                    pedidos.onData(replica, Wire.decode("DATA;" + replica + ";" + m.campos().get(0) + ";"
                        + chunk + ";1;" + b.encodeToString(s.salt()) + ";" + b.encodeToString(s.nonce()) + ";" + b.encodeToString(bytes)));
                }
            }
            return true;
        }
        List<Envio> deTipo(MensagemWire.Tipo tipo) { return envios.stream().filter(e -> e.mensagem().tipo() == tipo).toList(); }
        void ronda() throws Exception { reconciler.ronda().get(5, TimeUnit.SECONDS); }
        @Override public void close() throws Exception { reconciler.close(); pedidos.close(); }
    }

    @Test void suspeitaNaoReparaMasMortaDesencadeiaReparacaoLocal() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, true, "A", "B", "C");
            a.agora.set(TimeUnit.MILLISECONDS.toNanos(Wire.SUSPEITA_MS));
            a.viva("B"); a.viva("C"); a.viva("D");
            a.ronda();
            assertTrue(a.reparacoes.isEmpty());
            assertEquals(HeartbeatMonitor.Estado.SUSPEITA, a.registry.snapshot().stream().filter(r -> r.id().equals("A")).findFirst().orElseThrow().estado());
            a.agora.set(TimeUnit.MILLISECONDS.toNanos(Wire.MORTA_MS));
            a.viva("B"); a.viva("C"); a.viva("D");
            a.ronda();
            Reparacao reparacao = a.reparacoes.poll(1, TimeUnit.SECONDS);
            assertNotNull(reparacao); assertEquals(s.id(), reparacao.chunk()); assertEquals("lider", reparacao.origem());
        }
    }

    @Test void filaPriorizaMenosCopiasELimitaChunksPorRonda() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed duas = a.chunk(1, true, "A", "B");
            Sealed uma = a.chunk(11, true, "A");
            Sealed zero = a.chunk(21, true);
            for (int i = 0; i < Wire.REPARACOES_POR_RONDA; i++) a.chunk(31 + i * 10, true);
            a.ronda();
            assertEquals(Wire.REPARACOES_POR_RONDA, a.reparacoes.size());
            assertEquals(zero.id(), a.reparacoes.take().chunk());
            assertFalse(a.reparacoes.stream().anyMatch(r -> r.chunk().equals(duas.id()) || r.chunk().equals(uma.id())));
        }
    }

    @Test void fetchContornaFonteCorrompidaEVerificaAntesDeEntregarAoReparador() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, false, "B", "C");
            byte[] errados = s.ciphertext(); errados[0] ^= 1;
            a.fontes.put("B;" + s.id(), errados); a.fontes.put("C;" + s.id(), s.ciphertext());
            a.ronda();
            Reparacao reparacao = a.reparacoes.poll(3, TimeUnit.SECONDS);
            assertNotNull(reparacao); assertEquals("C", reparacao.origem());
            assertArrayEquals(s.ciphertext(), reparacao.dados().ciphertext());
            assertTrue(a.eventos.contains("INTEGRIDADE;" + s.id() + ";B"));
            assertEquals(2, a.deTipo(MensagemWire.Tipo.FETCH).size());
        }
    }

    @Test void excessoRemoveDaReplicaComMenosEspacoLivre() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, true, "A", "B", "C", "D");
            a.ronda();
            List<Envio> deletes = a.deTipo(MensagemWire.Tipo.DELETE);
            assertEquals(1, deletes.size()); assertEquals("B", deletes.get(0).replica());
            assertEquals(Set.of("A", "C", "D"), a.catalogo.copias(s.id()));
        }
    }

    @Test void inventarioReconciliaAusenciasRegressoEDesconhecidos() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, true, "A", "B", "C");
            a.agora.set(TimeUnit.MILLISECONDS.toNanos(Wire.MORTA_MS)); a.registry.atualizarEstados();
            a.reconciler.onInventario("A", Set.of());
            assertFalse(a.catalogo.copias(s.id()).contains("A"));
            a.reconciler.onInventario("A", Set.of(s.id(), "f".repeat(64)));
            assertTrue(a.catalogo.copias(s.id()).contains("A"));
            assertEquals(1, a.deTipo(MensagemWire.Tipo.DELETE).size());
            assertEquals("f".repeat(64), a.deTipo(MensagemWire.Tipo.DELETE).get(0).mensagem().campos().get(0));
            assertTrue(Files.readString(pasta.resolve("eventos-lider.txt")).contains(";REGRESSO;A"));
        }
    }

    @Test void publicaParaTodasAsVivasPeriodicamenteOuQuandoOCatalogoMuda() throws Exception {
        try (Ambiente a = new Ambiente()) {
            a.chunk(1, true, "A", "B", "C");
            a.ronda(); assertEquals(4, a.deTipo(MensagemWire.Tipo.MANIFESTO).size());
            assertEquals("1", a.deTipo(MensagemWire.Tipo.MANIFESTO).get(0).mensagem().campos().get(0));
            a.envios.clear();
            a.agora.set(TimeUnit.MILLISECONDS.toNanos(5000)); a.vivas(); a.ronda();
            assertTrue(a.deTipo(MensagemWire.Tipo.MANIFESTO).isEmpty());
            a.agora.set(TimeUnit.MILLISECONDS.toNanos(Wire.MANIFESTO_MS)); a.vivas(); a.ronda();
            assertEquals(4, a.deTipo(MensagemWire.Tipo.MANIFESTO).size());
            a.envios.clear(); a.chunk(11, true); a.ronda();
            assertEquals(4, a.deTipo(MensagemWire.Tipo.MANIFESTO).size());
            assertEquals("3", a.deTipo(MensagemWire.Tipo.MANIFESTO).get(0).mensagem().campos().get(0));
        }
    }

    @Test void enviaUmaProvaPorRondaERespostaCertaNaoRetiraCopia() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, true, "A", "B", "C"); a.desafios.preparar(s);
            a.ronda();
            assertEquals(1, a.deTipo(MensagemWire.Tipo.POSSE_PEDIDO).size());
            Envio envio = a.deTipo(MensagemWire.Tipo.POSSE_PEDIDO).get(0);
            List<String> c = envio.mensagem().campos();
            MessageDigest hash = MessageDigest.getInstance("SHA-256");
            hash.update(Base64.getDecoder().decode(c.get(4)));
            hash.update(s.ciphertext(), Integer.parseInt(c.get(2)), Integer.parseInt(c.get(3)));
            String esperado = java.util.HexFormat.of().formatHex(hash.digest());
            a.reconciler.onPosse(envio.replica(), Wire.decode("POSSE;" + envio.replica() + ";" + c.get(0) + ";" + esperado)).get();
            assertEquals(3, a.catalogo.copias(s.id()).size());
            a.ronda();
            assertEquals(2, a.deTipo(MensagemWire.Tipo.POSSE_PEDIDO).size());
            assertNotEquals(c.get(4), a.deTipo(MensagemWire.Tipo.POSSE_PEDIDO).get(1).mensagem().campos().get(4));
        }
    }

    @Test void posseErradaRetiraCopiaEReparaApenasNaRondaSeguinte() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, true, "A", "B", "C"); a.desafios.preparar(s); a.ronda();
            Envio envio = a.deTipo(MensagemWire.Tipo.POSSE_PEDIDO).get(0);
            String pedido = envio.mensagem().campos().get(0);
            a.reconciler.onPosse(envio.replica(), Wire.decode("POSSE;" + envio.replica() + ";" + pedido + ";" + "0".repeat(64))).get();
            assertEquals(2, a.catalogo.copias(s.id()).size()); assertTrue(a.reparacoes.isEmpty());
            assertTrue(a.eventos.stream().anyMatch(e -> e.startsWith("POSSE_FALHOU;" + s.id())));
            a.ronda(); assertNotNull(a.reparacoes.poll(1, TimeUnit.SECONDS));
        }
    }

    @Test void encerramentoDeixaTerminarOperacaoAtivaSemInterromperPersistencia() throws Exception {
        try (Ambiente a = new Ambiente()) {
            a.chunk(1, true, "A", "B", "C");
            var entrou = new java.util.concurrent.CountDownLatch(1);
            var continuar = new java.util.concurrent.CountDownLatch(1);
            var interrompida = new java.util.concurrent.atomic.AtomicBoolean();
            var primeira = new java.util.concurrent.atomic.AtomicBoolean(true);
            var relogio = java.util.concurrent.Executors.newSingleThreadScheduledExecutor();
            Reconciler reconciler = new Reconciler(pasta, a.catalogo, a.registry, a.crypto, a.desafios, a.pedidos,
                (e,s,o) -> CompletableFuture.completedFuture(false), id -> false, (t,m) -> {
                    if (Wire.decode(m).tipo() == MensagemWire.Tipo.MANIFESTO && primeira.getAndSet(false)) {
                        entrou.countDown();
                        try {
                            if (!continuar.await(3, TimeUnit.SECONDS)) throw new IllegalStateException("Prazo do teste excedido");
                            Files.writeString(pasta.resolve("operacao-concluida.txt"), "ok",
                                java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.WRITE,
                                java.nio.file.StandardOpenOption.SYNC);
                        } catch (InterruptedException e) {
                            interrompida.set(true); Thread.currentThread().interrupt(); throw new IllegalStateException(e);
                        } catch (java.io.IOException e) { throw new java.io.UncheckedIOException(e); }
                    }
                    return true;
                }, (t,d) -> {});
            try {
                var ronda = reconciler.ronda();
                assertTrue(entrou.await(3, TimeUnit.SECONDS));
                relogio.schedule(continuar::countDown, 50, TimeUnit.MILLISECONDS);
                reconciler.close();
                ronda.get(3, TimeUnit.SECONDS);
                assertFalse(interrompida.get());
                assertEquals("ok", Files.readString(pasta.resolve("operacao-concluida.txt")));
            } finally { continuar.countDown(); reconciler.close(); relogio.shutdownNow(); }
        }
    }
    @Test void timeoutDePosseTambemRetiraCopia() throws Exception {
        try (Ambiente a = new Ambiente(30)) {
            Sealed s = a.chunk(1, true, "A", "B", "C"); a.desafios.preparar(s); a.ronda();
            String evento;
            do { evento = a.eventos.poll(3, TimeUnit.SECONDS); assertNotNull(evento); }
            while (!evento.startsWith("POSSE_FALHOU;"));
            a.reconciler.onPosse("A", Wire.decode("POSSE;A;atrasado;" + "0".repeat(64))).get();
            assertEquals(2, a.catalogo.copias(s.id()).size());
        }
    }
}

package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RecoveryTest {
    @TempDir Path pasta;
    final class Ambiente implements AutoCloseable {
        final Catalog catalogo = new Catalog(pasta);
        final AtomicLong nanos = new AtomicLong();
        final ReplicaRegistry registry = new ReplicaRegistry(pasta, nanos::get);
        final ChunkCrypto crypto = new ChunkCrypto(new byte[32]);
        final Map<String, Sealed> fontes = new ConcurrentHashMap<>();
        final List<String> tentativas = new CopyOnWriteArrayList<>();
        final List<String> eventos = new CopyOnWriteArrayList<>();
        final LinkedBlockingQueue<String> pedidosEnviados = new LinkedBlockingQueue<>();
        final PedidosChunk pedidos;
        final Recovery recovery;
        Ambiente() throws Exception {
            pedidos = new PedidosChunk(this::enviar, (t,d) -> eventos.add(t + ";" + d), 120);
            recovery = new Recovery(catalogo, registry, pedidos, crypto, (t,d) -> eventos.add(t + ";" + d));
            hb("A", 10); hb("B", 20); hb("C", 30);
        }
        void hb(String replica, long atraso) {
            registry.onHeartbeat(replica, Wire.decode("HB;" + replica + ";" + (1000 - atraso)
                + ";8000000;0;0;0"), 1000);
        }
        Sealed chunk(long de, long ate, String... replicas) throws Exception {
            Chunk chunk = new Chunk();
            for (int i = 0; i < ate - de + 1; i++)
                chunk.adicionar(new Registo(de + i, 123, "1", "2", "registo-" + (de + i)));
            Sealed sealed = crypto.seal(chunk.selar(4096));
            adicionar(sealed, de, ate, replicas);
            return sealed;
        }
        void adicionar(Sealed sealed, long de, long ate, String... replicas) throws Exception {
            catalogo.adicionar(new ChunkSelado(sealed.id(), de, ate, sealed.ciphertext().length));
            for (String replica : replicas) {
                catalogo.confirmar(sealed.id(), replica);
                fontes.put(replica + ";" + sealed.id(), sealed);
            }
        }
        boolean enviar(String topico, String texto) {
            String replica = topico.substring("tpf-r-".length());
            MensagemWire pedido = Wire.decode(texto);
            assertEquals(MensagemWire.Tipo.FETCH, pedido.tipo());
            String id = pedido.campos().get(1);
            tentativas.add(replica + ";" + id); pedidosEnviados.add(texto);
            Sealed fonte = fontes.get(replica + ";" + id);
            if (fonte != null) {
                Base64.Encoder b = Base64.getEncoder();
                pedidos.onData(replica, Wire.decode(Wire.encode(MensagemWire.Tipo.DATA,
                    replica, pedido.campos().get(0), id, Integer.toString(fonte.keyVersion()),
                    b.encodeToString(fonte.salt()), b.encodeToString(fonte.nonce()), b.encodeToString(fonte.ciphertext()))));
            }
            return true;
        }
        @Override public void close() throws Exception { recovery.close(); pedidos.close(); }
    }

    @Test void filtraIntervaloOrdenaLsnEUsaApenasReplicasSemFicheirosLocais() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed segundo = a.chunk(4, 6, "A");
            Sealed primeiro = a.chunk(1, 3, "B");
            a.chunk(7, 9, "C");
            Recovery.Resultado resultado = a.recovery.recuperarDetalhado(2, 5);
            assertEquals(List.of(2L, 3L, 4L, 5L), resultado.registos().stream().map(Registo::getLsn).toList());
            assertEquals(List.of("registo-2", "registo-3", "registo-4", "registo-5"), resultado.registos().stream().map(Registo::getTexto).toList());
            assertEquals(Map.of(primeiro.id(), "B", segundo.id(), "A"), resultado.replicasPorChunk());
            assertEquals(2, a.tentativas.size());
            assertFalse(Files.exists(pasta.resolve("selados")));
            assertFalse(Files.exists(pasta.resolve("registos.log")));
            assertThrows(UnsupportedOperationException.class, () -> resultado.registos().clear());
        }
    }

    @Test void escolheCopiaComMenorAtrasoObservadoNosHeartbeats() throws Exception {
        try (Ambiente a = new Ambiente()) {
            a.hb("A", 50); a.hb("B", 5);
            Sealed s = a.chunk(1, 3, "A", "B");
            assertEquals(3, a.recovery.recuperar(1, 3).size());
            assertEquals(List.of("B;" + s.id()), a.tentativas);
        }
    }

    @Test void contornaHashCorrompidoRegistaUmaFalhaETentaCopiaSeguinte() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, 3, "A", "B");
            byte[] errados = s.ciphertext(); errados[0] ^= 1;
            a.fontes.put("A;" + s.id(), new Sealed(s.id(), 1, s.salt(), s.nonce(), errados));
            Recovery.Resultado resultado = a.recovery.recuperarDetalhado(1, 3);
            assertEquals("B", resultado.replicasPorChunk().get(s.id()));
            assertEquals(List.of(new Recovery.FalhaIntegridade(s.id(), "A", "hash")), resultado.falhasIntegridade());
            assertEquals(List.of("A;" + s.id(), "B;" + s.id()), a.tentativas);
            assertEquals(java.util.Set.of("B"), a.catalogo.copias(s.id()));
            assertEquals(1, a.eventos.stream().filter(e -> e.startsWith("INTEGRIDADE;")).count());
        }
    }

    @Test void hashEVerificadoAntesDaAutenticacaoMesmoComNonceTambemAdulterado() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, 1, "A", "B");
            byte[] errados = s.ciphertext(); errados[0] ^= 1;
            byte[] nonce = s.nonce(); nonce[0] ^= 1;
            a.fontes.put("A;" + s.id(), new Sealed(s.id(), 1, s.salt(), nonce, errados));
            assertEquals("hash", a.recovery.recuperarDetalhado(1, 1).falhasIntegridade().get(0).motivo());
        }
    }

    @Test void contornaFalhaGcmMesmoQuandoOHashCoincide() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, 3, "A", "B");
            byte[] nonce = s.nonce(); nonce[0] ^= 1;
            a.fontes.put("A;" + s.id(), new Sealed(s.id(), 1, s.salt(), nonce, s.ciphertext()));
            Recovery.Resultado resultado = a.recovery.recuperarDetalhado(1, 3);
            assertEquals("B", resultado.replicasPorChunk().get(s.id()));
            assertEquals(List.of(new Recovery.FalhaIntegridade(s.id(), "A", "autenticacao")), resultado.falhasIntegridade());
            assertEquals(java.util.Set.of("B"), a.catalogo.copias(s.id()));
            assertEquals(1, a.eventos.stream().filter(e -> e.startsWith("INTEGRIDADE;")).count());
        }
    }

    @Test void timeoutTentaSeguinteSemFalhaDeIntegridade() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, 2, "A", "B");
            a.fontes.remove("A;" + s.id());
            Recovery.Resultado resultado = a.recovery.recuperarDetalhado(1, 2);
            assertEquals("B", resultado.replicasPorChunk().get(s.id()));
            assertTrue(resultado.falhasIntegridade().isEmpty());
            assertFalse(a.eventos.stream().anyMatch(e -> e.startsWith("INTEGRIDADE;")));
            assertEquals(java.util.Set.of("A", "B"), a.catalogo.copias(s.id()));
        }
    }

    @Test void incluiSuspeitasEExcluiMortas() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, 1, "A", "B", "C");
            a.nanos.set(TimeUnit.MILLISECONDS.toNanos(Wire.SUSPEITA_MS));
            a.hb("B", 20); a.hb("C", 30);
            assertEquals(1, a.recovery.recuperar(1, 1).size());
            assertEquals("A;" + s.id(), a.tentativas.get(0));
            a.tentativas.clear();
            a.nanos.set(TimeUnit.MILLISECONDS.toNanos(Wire.MORTA_MS));
            a.hb("B", 20); a.hb("C", 30);
            a.recovery.recuperar(1, 1);
            assertEquals(List.of("B;" + s.id()), a.tentativas);
        }
    }

    @Test void todasAsCopiasInvalidasIndicamLsnEmFaltaSemRecorrerADadosLocaisValidos() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Sealed s = a.chunk(1, 3, "A"); a.fontes.clear();
            Path selados = Files.createDirectory(pasta.resolve("selados"));
            Files.write(selados.resolve(s.id() + ".bin"), s.ciphertext());
            Files.writeString(selados.resolve(s.id() + ".hdr"), "1;" + Base64.getEncoder().encodeToString(s.salt())
                + ";" + Base64.getEncoder().encodeToString(s.nonce()));
            String log = "dados locais que a recuperacao nao pode consultar";
            Files.writeString(pasta.resolve("registos.log"), log);
            Recovery.RecuperacaoIncompletaException erro = assertThrows(Recovery.RecuperacaoIncompletaException.class,
                () -> a.recovery.recuperar(1, 3));
            assertEquals(List.of(new Recovery.Intervalo(1, 3)), erro.emFalta());
            assertTrue(erro.parcial().registos().isEmpty());
            assertEquals(log, Files.readString(pasta.resolve("registos.log")));
            assertArrayEquals(s.ciphertext(), Files.readAllBytes(selados.resolve(s.id() + ".bin")));
            assertTrue(a.eventos.stream().anyMatch(e -> e.startsWith("ERRO;")));
        }
    }

    @Test void lacunasDoCatalogoETrechosNaoRecuperadosSaoReportadosComResultadoParcial() throws Exception {
        try (Ambiente a = new Ambiente()) {
            a.chunk(1, 3, "A"); a.chunk(7, 9, "B");
            Recovery.RecuperacaoIncompletaException erro = assertThrows(Recovery.RecuperacaoIncompletaException.class,
                () -> a.recovery.recuperarDetalhado(1, 10));
            assertEquals(List.of(new Recovery.Intervalo(4, 6), new Recovery.Intervalo(10, 10)), erro.emFalta());
            assertEquals(List.of(1L, 2L, 3L, 7L, 8L, 9L), erro.parcial().registos().stream().map(Registo::getLsn).toList());
            assertEquals("LSN em falta: 4..6, 10", erro.getMessage());
        }
    }

    @Test void conteudoAutenticadoMasIncompativelComCatalogoNaoEApresentadoComoSucesso() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Chunk chunk = new Chunk(); chunk.adicionar(new Registo(50, 123, "1", "2", "fora do intervalo"));
            Sealed s = a.crypto.seal(chunk.selar(4096)); a.adicionar(s, 1, 1, "A");
            Recovery.RecuperacaoIncompletaException erro = assertThrows(Recovery.RecuperacaoIncompletaException.class,
                () -> a.recovery.recuperar(1, 1));
            assertEquals("conteudo", erro.parcial().falhasIntegridade().get(0).motivo());
        }
    }

    @Test void intervaloGiganteNaoEnumeraLsnEmFaltaNemTransbordaNoUltimoLsn() throws Exception {
        try (Ambiente a = new Ambiente()) {
            Recovery.RecuperacaoIncompletaException erro = assertThrows(Recovery.RecuperacaoIncompletaException.class,
                () -> a.recovery.recuperar(1, Long.MAX_VALUE));
            assertEquals(List.of(new Recovery.Intervalo(1, Long.MAX_VALUE)), erro.emFalta());
            a.chunk(Long.MAX_VALUE, Long.MAX_VALUE, "A");
            assertEquals(Long.MAX_VALUE, a.recovery.recuperar(Long.MAX_VALUE, Long.MAX_VALUE).get(0).getLsn());
        }
    }

    @Test void rejeitaIntervalosInvalidosAntesDeEnviarPedidos() throws Exception {
        try (Ambiente a = new Ambiente()) {
            assertThrows(IllegalArgumentException.class, () -> a.recovery.recuperar(0, 3));
            assertThrows(IllegalArgumentException.class, () -> a.recovery.recuperar(3, 2));
            assertThrows(ExecutionException.class, () -> a.recovery.recuperarAsync(-1, 3).get());
            assertTrue(a.tentativas.isEmpty());
        }
    }

    @Test void encerrarConcluiOperacoesAtivasEEmFila() throws Exception {
        try (Ambiente a = new Ambiente()) {
            a.chunk(1, 3, "A"); a.fontes.clear();
            var primeira = a.recovery.recuperarAsync(1, 3);
            assertNotNull(a.pedidosEnviados.poll(2, TimeUnit.SECONDS));
            var segunda = a.recovery.recuperarAsync(1, 3);
            a.recovery.close();
            assertTrue(primeira.isCompletedExceptionally()); assertTrue(segunda.isCompletedExceptionally());
            assertTrue(a.recovery.recuperarAsync(1, 3).isCompletedExceptionally());
        }
    }
}

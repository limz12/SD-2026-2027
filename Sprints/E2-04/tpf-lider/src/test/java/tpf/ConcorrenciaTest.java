package tpf;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ConcorrenciaTest {
    @TempDir Path pasta;

    @Test void confirmacoesParalelasNaoPerdemCopiasNemPublicamEstadosParciais() throws Exception {
        Catalog catalogo = new Catalog(pasta);
        List<String> ids = new ArrayList<>();
        for (int i = 1; i <= 12; i++) {
            String id = String.format("%064x", i);
            ids.add(id);
            catalogo.adicionar(new ChunkSelado(id, i, i, 100));
        }
        List<EntradaCatalogo> antes = catalogo.snapshot();
        var executor = Executors.newFixedThreadPool(3);
        CountDownLatch leituraInicial = new CountDownLatch(1), escritores = new CountDownLatch(2);
        CyclicBarrier partida = new CyclicBarrier(3);
        try {
            List<Future<?>> tarefas = new ArrayList<>();
            for (String replica : List.of("A", "B")) tarefas.add(executor.submit(() -> {
                try {
                    partida.await(5, TimeUnit.SECONDS);
                    assertTrue(leituraInicial.await(5, TimeUnit.SECONDS));
                    for (String id : ids) catalogo.confirmar(id, replica);
                    return null;
                } finally { escritores.countDown(); }
            }));
            tarefas.add(executor.submit(() -> {
                partida.await(5, TimeUnit.SECONDS);
                int leituras = 0;
                do {
                    List<EntradaCatalogo> snapshot = catalogo.snapshot();
                    leituraInicial.countDown();
                    assertEquals(12, snapshot.size());
                    for (EntradaCatalogo entrada : snapshot) {
                        assertEquals(entrada.replicas().size() >= Wire.acksParaDuravel(),
                            entrada.estado() == EntradaCatalogo.Estado.DURAVEL);
                    }
                    // A leitura do ficheiro não usa o monitor do catálogo: observa publicações atómicas.
                    List<String> linhas = Files.readAllLines(pasta.resolve("catalogo.txt"));
                    assertEquals(12, linhas.size());
                    for (String linha : linhas) {
                        String[] c = linha.split(";", -1);
                        assertEquals(6, c.length);
                        int copias = c[4].isEmpty() ? 0 : c[4].split(",").length;
                        assertEquals(copias >= Wire.acksParaDuravel(), c[5].equals("DURAVEL"));
                    }
                    leituras++;
                } while (escritores.getCount() != 0 || leituras < 50);
                return null;
            }));
            for (Future<?> tarefa : tarefas) tarefa.get(15, TimeUnit.SECONDS);
            for (String id : ids) assertEquals(Set.of("A", "B"), catalogo.copias(id));
            assertTrue(antes.stream().allMatch(e -> e.replicas().isEmpty()));
            Catalog reaberto = new Catalog(pasta);
            assertEquals(catalogo.snapshot(), reaberto.snapshot());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test void duasColocacoesSimultaneasNaoReservamOMesmoEspacoLivre() throws Exception {
        ReplicaRegistry registry = new ReplicaRegistry(pasta);
        long tamanho = 100000, quota = tamanho + Wire.MARGEM_BYTES + 1;
        registry.onHeartbeat("A", Wire.decode("HB;A;0;" + quota));
        var executor = Executors.newFixedThreadPool(2);
        CyclicBarrier partida = new CyclicBarrier(2);
        try {
            List<Future<List<String>>> tarefas = new ArrayList<>();
            for (int i = 1; i <= 2; i++) {
                String chunk = String.format("%064x", i);
                tarefas.add(executor.submit(() -> {
                    partida.await(5, TimeUnit.SECONDS);
                    return registry.reserveAndChoose(chunk, tamanho, 1, Set.of());
                }));
            }
            int escolhas = 0;
            for (Future<List<String>> tarefa : tarefas) escolhas += tarefa.get(5, TimeUnit.SECONDS).size();
            assertEquals(1, escolhas);
            ReplicaRegistry.Replica replica = registry.snapshot().get(0);
            assertEquals(tamanho, replica.reservados());
            assertTrue(replica.usados() + replica.reservados() <= replica.quota());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test void consumidoresConcorrentesNaoReutilizamDesafiosMesmoAposReabrir() throws Exception {
        DesafiosPosse desafios = new DesafiosPosse(pasta);
        Sealed chunk = new ChunkCrypto(new byte[32]).seal(new byte[4096]);
        desafios.preparar(chunk);
        int n = Wire.DESAFIOS_POR_CHUNK;
        CyclicBarrier partida = new CyclicBarrier(n);
        var executor = Executors.newFixedThreadPool(n);
        try {
            List<Future<DesafiosPosse.Desafio>> tarefas = new ArrayList<>();
            for (int i = 0; i < n; i++) tarefas.add(executor.submit(() -> {
                partida.await(5, TimeUnit.SECONDS);
                return desafios.consumir(chunk.id());
            }));
            Set<String> nonces = new HashSet<>();
            for (var tarefa : tarefas) {
                DesafiosPosse.Desafio desafio = tarefa.get(10, TimeUnit.SECONDS);
                assertNotNull(desafio);
                assertTrue(nonces.add(desafio.nonce()));
            }
            assertEquals(n, nonces.size());
            assertNull(desafios.consumir(chunk.id()));
            assertNull(new DesafiosPosse(pasta).consumir(chunk.id()));
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}

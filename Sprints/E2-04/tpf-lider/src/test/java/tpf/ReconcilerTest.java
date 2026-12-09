package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ReconcilerTest {
    @TempDir Path dados;
    @Test void inventarioRemoveCopiaQueDesapareceuDoDisco() throws Exception {
        EscritaReplicada escrita = new EscritaReplicada(dados);
        try {
            String id = "a".repeat(64);
            escrita.catalogo().adicionar(new ChunkSelado(id, 1, 1, 10));
            escrita.catalogo().confirmar(id, "a");
            escrita.catalogo().confirmar(id, "b");
            try (Reconciler reconciler = new Reconciler(escrita)) {
                reconciler.onInventario("a", "");
            }
            assertFalse(escrita.catalogo().copias(id).contains("a"));
            assertTrue(escrita.catalogo().copias(id).contains("b"));
        } finally { escrita.close(); }
    }
    @Test void replicaMortaProvocaStoreDeReparacao() throws Exception {
        byte[] chave = new byte[32];
        Sealed sealed = new ChunkCrypto(chave).seal("cifrado".getBytes());
        Path selados = Files.createDirectory(dados.resolve("selados"));
        Files.write(selados.resolve(sealed.id() + ".bin"), sealed.ciphertext());
        Files.writeString(selados.resolve(sealed.id() + ".hdr"), sealed.keyVersion() + ";"
                + Base64.getEncoder().encodeToString(sealed.salt()) + ";"
                + Base64.getEncoder().encodeToString(sealed.nonce()));
        EscritaReplicada escrita = new EscritaReplicada(dados);
        try {
            ChunkSelado chunk = new ChunkSelado(sealed.id(), 1, 1, sealed.ciphertext().length);
            escrita.catalogo().adicionar(chunk);
            for (String id : List.of("a", "b", "c")) escrita.catalogo().confirmar(chunk.id(), id);
            for (String id : List.of("a", "b", "c", "d")) escrita.registry().onHeartbeat(id,
                    new MensagemWire(MensagemWire.Tipo.HB, List.of(id, "0", "1000000", "0")));
            escrita.registry().atualizarEstados(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Wire.MORTA_MS + 1));
            for (String id : List.of("a", "b", "d")) escrita.registry().onHeartbeat(id,
                    new MensagemWire(MensagemWire.Tipo.HB, List.of(id, "0", "1000000", "0")));
            List<String> enviados = java.util.Collections.synchronizedList(new ArrayList<>());
            escrita.configurarRecuperacao(chave, (topico, mensagem) -> true);
            escrita.iniciar((topico, mensagem) -> { enviados.add(topico + ":" + mensagem); return true; });
            escrita.configurarR(3).get(5, TimeUnit.SECONDS);
            var concluida = new java.util.concurrent.CountDownLatch(1);
            escrita.naFila(concluida::countDown);
            assertTrue(concluida.await(5, TimeUnit.SECONDS));
            assertTrue(enviados.stream().anyMatch(s -> s.startsWith("tpf-r-d:STORE;")));
            assertFalse(enviados.stream().anyMatch(s -> s.startsWith("tpf-r-c:STORE;")));
        } finally { escrita.close(); }
    }
}

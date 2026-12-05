package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OperacoesReplicaTest {
    @TempDir Path pasta;
    private byte[] dados;
    private String id;
    private String salt;
    private String nonce;
    private String hdr;
    private ArmazemReplica armazem;
    private OperacoesReplica operacoes;
    private final List<String> eventos = new ArrayList<>();

    @BeforeEach void preparar() throws Exception {
        dados = new byte[4096];
        for (int i = 0; i < dados.length; i++) dados[i] = (byte) i;
        id = hash(dados);
        salt = b64(new byte[32]); nonce = b64(new byte[12]);
        hdr = "1;" + salt + ";" + nonce;
        armazem = new ArmazemReplica(pasta, 8192);
        operacoes = criar(armazem, 8192);
    }

    private OperacoesReplica criar(ArmazemReplica armazenamento, long quota) {
        return new OperacoesReplica("A", quota, armazenamento, (tipo, detalhe) -> eventos.add(tipo + ";" + detalhe));
    }
    private MensagemWire executar(String texto) throws IOException { return operacoes.processar(Wire.decode(texto)); }
    private MensagemWire guardar() throws IOException {
        return executar("STORE;" + id + ";1;" + salt + ";" + nonce + ";4096;" + b64(dados));
    }
    private String manifesto(int versao) {
        return "MANIFESTO;" + versao + ";" + id + ";1;" + salt + ";" + nonce + ";" + b64(dados);
    }
    private static String b64(byte[] bytes) { return Base64.getEncoder().encodeToString(bytes); }
    private static String hash(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    @Test void storeSoConfirmaDepoisDePersistirParEFetchPreservaPedido() throws Exception {
        MensagemWire ack = guardar();
        assertEquals("ACK;A;" + id + ";" + id, ack.encode());
        assertArrayEquals(dados, Files.readAllBytes(pasta.resolve(id + ".bin")));
        assertEquals(hdr, Files.readString(pasta.resolve(id + ".hdr")));
        MensagemWire data = executar("FETCH;pedido-27;" + id);
        assertEquals("DATA;A;pedido-27;" + id + ";" + hdr + ";" + b64(dados), data.encode());
    }

    @Test void fetchDevolveCorrupcaoSemCorrigirOuApagarInclusiveFicheiroVazio() throws Exception {
        guardar();
        byte[] adulterados = dados.clone(); adulterados[5] ^= 1;
        Path bin = pasta.resolve(id + ".bin");
        Files.write(bin, adulterados);
        assertArrayEquals(adulterados, Base64.getDecoder().decode(executar("FETCH;p1;" + id).campos().get(6)));
        assertArrayEquals(adulterados, Files.readAllBytes(bin));
        Files.write(bin, new byte[0]);
        assertEquals("", executar("FETCH;p2;" + id).campos().get(6));
        assertTrue(Files.exists(bin));
    }

    @Test void pedidosSemChunkNaoRespondem() throws Exception {
        assertNull(executar("FETCH;p1;" + id));
        assertNull(executar("POSSE?;p1;" + id + ";0;1024;" + nonce));
        assertNull(executar("MANIFESTO?;p1"));
    }

    @Test void deleteRemoveParAtualizaUsadosERegistaEvento() throws Exception {
        guardar();
        assertEquals(4096, armazem.usados());
        assertNull(executar("DELETE;" + id));
        assertFalse(Files.exists(pasta.resolve(id + ".bin")));
        assertFalse(Files.exists(pasta.resolve(id + ".hdr")));
        assertEquals(0, armazem.usados());
        assertTrue(eventos.contains("REMOVIDO;" + id));
        executar("DELETE;" + id);
        assertEquals(1, eventos.stream().filter(e -> e.startsWith("REMOVIDO;")).count());
    }

    @Test void manifestoSoAvancaVersaoEReabreDepoisDeReinicio() throws Exception {
        executar(manifesto(5));
        byte[] versao5 = Files.readAllBytes(pasta.resolve("manifesto.bin"));
        executar(manifesto(2));
        executar(manifesto(5));
        assertArrayEquals(versao5, Files.readAllBytes(pasta.resolve("manifesto.bin")));
        assertEquals(manifesto(5), executar("MANIFESTO?;p1").encode());
        armazem = new ArmazemReplica(pasta, 8192); operacoes = criar(armazem, 8192);
        assertEquals(5, armazem.versaoManifesto());
        executar(manifesto(6));
        assertEquals(manifesto(6), executar("MANIFESTO?;p2").encode());
        try (var ficheiros = Files.list(pasta)) {
            assertFalse(ficheiros.anyMatch(f -> f.toString().endsWith(".tmp")));
        }
        assertEquals(0, armazem.usados());
        assertTrue(armazem.inventario().isEmpty());
    }

    @Test void falhaDePersistenciaNaoPublicaVersaoEmMemoria() throws Exception {
        // Um diretorio impede substituir o destino por manifesto.bin.
        Files.createDirectory(pasta.resolve("manifesto.bin"));
        Files.writeString(pasta.resolve("manifesto.bin/bloqueio"), "x");
        assertThrows(IOException.class, () -> executar(manifesto(5)));
        assertEquals(0, armazem.versaoManifesto());
        assertNull(armazem.manifesto());
        try (var ficheiros = Files.list(pasta)) {
            assertFalse(ficheiros.anyMatch(f -> f.toString().endsWith(".tmp")));
        }
    }

    @Test void posseCalculaNonceSeguidoDoIntervaloPedido() throws Exception {
        guardar();
        byte[] nonceProva = new byte[] { 9, 8, 7 };
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        digest.update(nonceProva); digest.update(dados, 250, 1024);
        String esperado = HexFormat.of().formatHex(digest.digest());
        assertEquals("POSSE;A;p1;" + esperado,
            executar("POSSE?;p1;" + id + ";250;1024;" + b64(nonceProva)).encode());
        assertNull(executar("POSSE?;p2;" + id + ";4000;1024;" + b64(nonceProva)));
    }

    @Test void inventarioEHeartbeatReportamEstadoAtualSemMetadados() throws Exception {
        guardar(); executar(manifesto(3));
        Files.writeString(pasta.resolve("nao-e-chunk.bin"), "ignorar");
        assertEquals("INVENTARIO;A;p1;1;" + id, executar("INVENTARIO?;p1").encode());
        assertEquals("HB;A;123;8192;4096;1;3", operacoes.heartbeat(123).encode());
        Files.delete(pasta.resolve(id + ".bin"));
        assertEquals("INVENTARIO;A;p2;0;", executar("INVENTARIO?;p2").encode());
        assertEquals("HB;A;124;8192;0;0;3", operacoes.heartbeat(124).encode());
    }

    @Test void quotaEHashInvalidoNaoGeramAck() throws Exception {
        operacoes = criar(new ArmazemReplica(pasta, 100), 100);
        assertNull(guardar());
        assertTrue(eventos.stream().anyMatch(e -> e.startsWith("QUOTA;")));
        assertFalse(Files.exists(pasta.resolve(id + ".bin")));
        operacoes = criar(armazem, 8192);
        assertThrows(IOException.class, () -> executar("STORE;" + "f".repeat(64)
            + ";1;" + salt + ";" + nonce + ";4096;" + b64(dados)));
    }

    @Test void storeValidoRepoeCopiaCorrompidaEContinuaIdempotente() throws Exception {
        guardar();
        Files.write(pasta.resolve(id + ".bin"), new byte[] { 1, 2, 3 });
        guardar();
        assertArrayEquals(dados, Files.readAllBytes(pasta.resolve(id + ".bin")));
        guardar();
        assertEquals(4096, armazem.usados());
        assertTrue(eventos.contains("STORE;" + id + " EXISTENTE"));
    }

    @Test void storeLegadoContinuaAceiteENaoHaDadosNoInventarioSemPar() throws Exception {
        assertNotNull(executar("STORE;" + id + ";" + b64(hdr.getBytes(StandardCharsets.UTF_8)) + ";" + b64(dados)));
        Files.delete(pasta.resolve(id + ".hdr"));
        assertNull(executar("FETCH;p1;" + id));
        assertEquals("INVENTARIO;A;p1;0;", executar("INVENTARIO?;p1").encode());
        assertEquals(4096, armazem.usados());
    }
}

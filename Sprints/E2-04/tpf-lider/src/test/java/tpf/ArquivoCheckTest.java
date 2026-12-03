package tpf;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ArquivoCheckTest {
    @TempDir Path pasta;

    Path lider() throws IOException {
        Path lider = Files.createDirectory(pasta.resolve("lider"));
        Files.writeString(lider.resolve("registos.log"), "");
        Files.writeString(lider.resolve("catalogo.txt"), "");
        return lider;
    }

    Path replica(String id, Long quota) throws IOException {
        Path rep = Files.createDirectory(pasta.resolve("dados-" + id));
        if (quota != null) Files.writeString(rep.resolve("replica-info.txt"), id + ";" + quota + "\n");
        return rep;
    }

    Registo registo(long lsn, String texto) { return new Registo(lsn, 10, "1", "2", texto); }

    void log(Path caminho, Registo... registos) throws IOException {
        StringBuilder linhas = new StringBuilder();
        for (Registo r : registos) linhas.append(r.toLine()).append('\n');
        Files.writeString(caminho, linhas);
    }

    String chunk(Path replica, byte[] bytes) throws Exception {
        String id = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        Files.write(replica.resolve(id + ".bin"), bytes);
        Files.writeString(replica.resolve(id + ".hdr"), "cabeçalho opaco");
        return id;
    }

    Map<String, String> snapshot() throws Exception {
        Map<String, String> bytes = new LinkedHashMap<>();
        try (var paths = Files.walk(pasta)) {
            for (Path p : paths.filter(Files::isRegularFile).sorted().toList()) {
                bytes.put(pasta.relativize(p).toString(), HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(p))));
            }
        }
        return bytes;
    }

    @Test void seisSecoesEAnaliseSemQualquerEscrita() throws Exception {
        Path lider = lider(), a = replica("A", 100L), b = replica("B", 200L);
        log(lider.resolve("registos.log"), registo(1, "mensagem de referência suficientemente longa"));
        Files.copy(lider.resolve("registos.log"), lider.resolve("registos-referencia.log"));
        String id = chunk(a, new byte[10]); chunk(b, new byte[10]);
        Files.writeString(lider.resolve("catalogo.txt"), id + ";1;1;10;A,B;DURAVEL\n");
        Files.writeString(lider.resolve("eventos-lider.txt"), "1;CONFIG_R;3;2\n");
        Map<String, String> antes = snapshot();
        String relatorio = ArquivoCheck.analisar(lider, List.of(a, b), null);
        assertEquals(antes, snapshot());
        for (String secao : List.of("1. Durabilidade", "2. Replicação final", "3. Ocupação",
                "4. Reparações", "5. Zero-knowledge", "6. Integridade")) assertTrue(relatorio.contains(secao));
        assertTrue(relatorio.contains("DURAVEIS PERDIDOS: 0 registos []"));
        assertTrue(relatorio.contains("<R=0; =R=1; >R=0"));
        assertTrue(relatorio.contains("A;usados=10;quota=100;percentagem=10.000%"));
        assertTrue(relatorio.contains("Desvio-padrão populacional=2.500"));
        assertTrue(relatorio.contains("ficheiros com ocorrências=0"));
    }

    @Test void distinguePerdasDuraveisSeladasEAbertasDoHistoricoPreservado() throws Exception {
        Path lider = lider(), a = replica("A", 100L);
        String c1 = "1".repeat(64), c2 = "2".repeat(64);
        log(lider.resolve("registos.log"), registo(1, "original"));
        log(lider.resolve("registos-referencia.log"), registo(1, "original"), registo(2, "perdido durável"),
            registo(3, "selado"), registo(4, "aberto"), registo(Long.MAX_VALUE, "aberto extremo"));
        Files.writeString(lider.resolve("eventos-referencia.txt"),
            "1;SELADO;chunkId=" + c1 + ";lsn=1..2;tamanho=10\n2;DURAVEL;" + c1
                + "\n3;SELADO;chunkId=" + c2 + ";lsn=3..3;tamanho=10\n");
        String relatorio = ArquivoCheck.analisar(lider, List.of(a), null);
        assertTrue(relatorio.contains("DURAVEIS PERDIDOS: 1 registos [2]"));
        assertTrue(relatorio.contains("Selados sem DURAVEL: 1 registos [3]"));
        assertTrue(relatorio.contains("Nunca selados segundo os eventos disponíveis: 2 registos [4, " + Long.MAX_VALUE + "]"));
    }

    @Test void mesmoLsnAlteradoNaoPassaComoRegistoIdentico() throws Exception {
        Path lider = lider(), a = replica("A", null);
        log(lider.resolve("registos.log"), registo(1, "texto final"));
        log(lider.resolve("registos-referencia.log"), registo(1, "texto anterior"));
        String relatorio = ArquivoCheck.analisar(lider, List.of(a), null);
        assertTrue(relatorio.contains("Mesmo LSN com conteúdo/metadados diferentes: 1 registos [1]"));
        assertTrue(relatorio.contains("quota=DESCONHECIDA"));
        assertTrue(relatorio.contains("Desvio-padrão: INDETERMINADO"));
    }

    @Test void corrupcaoParIncompletoECopiaDesconhecidaNaoContamComoValidas() throws Exception {
        Path lider = lider(), a = replica("A", 1L), b = replica("B", 0L), c = replica("C", 100L);
        String id = chunk(a, new byte[]{1, 2, 3});
        chunk(b, new byte[]{1, 2, 3}); chunk(c, new byte[]{1, 2, 3});
        Files.write(a.resolve(id + ".bin"), new byte[]{9, 2, 3});
        Files.delete(b.resolve(id + ".hdr"));
        String desconhecido = chunk(c, new byte[]{7, 8});
        Files.writeString(lider.resolve("catalogo.txt"), id + ";1;1;3;A,B,D;DURAVEL\n");
        String relatorio = ArquivoCheck.analisar(lider, List.of(a, b, c), null);
        assertTrue(relatorio.contains("físicas=[A, B, C];hash/par válidos=[C];catálogo=[A, B, D];ausentes=[D];não catalogadas=[C]"));
        assertTrue(relatorio.contains(desconhecido + ";físicas=[C]"));
        assertTrue(relatorio.contains(";DESCONHECIDO"));
        assertTrue(relatorio.contains(";QUOTA EXCEDIDA"));
        assertTrue(relatorio.contains("percentagem=INDEFINIDA (quota zero)"));
        assertTrue(relatorio.contains("<R=1; =R=0; >R=0"));
    }

    @Test void encontraTextoUnicodeEmBinarioESubpastasIncluindoFronteiraDeBloco() throws Exception {
        Path lider = lider(), a = replica("A", 100000L);
        String texto = "á😀漢字éçõ🚀Z"; // nove pontos de código, mais de nove bytes UTF-8
        log(lider.resolve("registos.log"), registo(1, texto));
        byte[] dados = new byte[65532 + texto.getBytes(StandardCharsets.UTF_8).length + 4];
        System.arraycopy(texto.getBytes(StandardCharsets.UTF_8), 0, dados, 65532, texto.getBytes(StandardCharsets.UTF_8).length);
        Path sub = Files.createDirectory(a.resolve("sub"));
        Files.write(sub.resolve("fuga.bin"), dados);
        String relatorio = ArquivoCheck.analisar(lider, List.of(a), null);
        assertTrue(relatorio.contains("TEXTO EM CLARO;A;sub"));
        assertTrue(relatorio.contains("ficheiros com ocorrências=1"));
        assertFalse(relatorio.contains(texto)); // relatório não divulga o conteúdo encontrado
    }

    @Test void oitoCaracteresNaoSaoFugaENoveEmTextoMaiorSao() throws Exception {
        Path lider = lider(), a = replica("A", 100L);
        log(lider.resolve("registos.log"), registo(1, "12345678"));
        Files.writeString(a.resolve("teste"), "12345678");
        assertTrue(ArquivoCheck.analisar(lider, List.of(a), null).contains("nenhum texto de referência com mais de 8"));
        log(lider.resolve("registos.log"), registo(1, "antes-123456789-depois"));
        assertTrue(ArquivoCheck.analisar(lider, List.of(a), null).contains("ficheiros com ocorrências=0"));
        Files.writeString(a.resolve("teste"), "123456789");
        assertTrue(ArquivoCheck.analisar(lider, List.of(a), null).contains("ficheiros com ocorrências=1"));
    }

    @Test void correlacionaAckComDestinoIgnorandoAckInicialEReparacoesAlheias() throws Exception {
        Path lider = lider(), a = replica("A", 100L);
        String id = "a".repeat(64), outro = "b".repeat(64);
        Files.writeString(lider.resolve("eventos-lider.txt"), "5;ACK;" + id + ";A\n"
            + "20;MORTA;A\n21;ACK;" + id + ";B\n22;REPARACAO;" + outro + ";local;D\n"
            + "23;ACK;" + outro + ";D\n30;REPARACAO;" + id + ";local;D\n"
            + "35;ACK;" + id + ";C\n40;ACK;" + id + ";D\n"
            + "41;REPARACAO;" + id + ";local;E\n"
            + "45;INTEGRIDADE;" + id + ";B\n46;POSSE_FALHOU;" + id + ";C;timeout\n");
        Path falhas = pasta.resolve("falhas.txt");
        Files.writeString(falhas, "A;10\nA;100\n");
        String relatorio = ArquivoCheck.analisar(lider, List.of(a), falhas);
        assertTrue(relatorio.contains("A;falha=10;MORTA=20;primeiro REPARACAO=30;último ACK correspondente=40;chunks reparados=1;envios pendentes=1;início após falha(ms)=20;duração observada(ms)=10"));
        assertTrue(relatorio.contains("A;falha=100;MORTA=N/D;reparação=N/D"));
        assertTrue(relatorio.contains("B;INTEGRIDADE=1;POSSE_FALHOU=0"));
        assertTrue(relatorio.contains("C;INTEGRIDADE=0;POSSE_FALHOU=1"));
    }

    @Test void referenciaEmFaltaNaoEApresentadaComoZeroPerdas() throws Exception {
        Path lider = lider(), a = replica("A", null);
        String relatorio = ArquivoCheck.analisar(lider, List.of(a), null);
        assertTrue(relatorio.contains("INDETERMINADA: falta registos-referencia.log"));
        assertFalse(relatorio.contains("DURAVEIS PERDIDOS: 0"));
    }

    @Test void reinicioRepescaRInicialEEventosSobrepostosNaoDuplicamContagens() throws Exception {
        Path lider = lider(), a = replica("A", 100L);
        String evento = "5;INTEGRIDADE;" + "a".repeat(64) + ";B\n";
        Files.writeString(lider.resolve("eventos-referencia.txt"), evento);
        Files.writeString(lider.resolve("eventos-lider.txt"), "1;CONFIG_R;3;2\n" + evento + evento + "6;CONFIG_INICIAL;4\n");
        String relatorio = ArquivoCheck.analisar(lider, List.of(a), null);
        assertTrue(relatorio.contains("R final=4"));
        assertTrue(relatorio.contains("B;INTEGRIDADE=2;POSSE_FALHOU=0"));
    }

    @Test void referenciaSemEventosNaoPermiteClassificarPerdas() throws Exception {
        Path lider = lider(), a = replica("A", 100L);
        log(lider.resolve("registos-referencia.log"), registo(1, "registo de referência"));
        String relatorio = ArquivoCheck.analisar(lider, List.of(a), null);
        assertTrue(relatorio.contains("LSN ausentes: 1 registos [1]"));
        assertTrue(relatorio.contains("Classificação da durabilidade INDETERMINADA"));
        assertFalse(relatorio.contains("DURAVEIS PERDIDOS: 0"));
    }

    @Test void rejeitaFicheirosInvalidosEPastasRepetidasSemOsModificar() throws Exception {
        Path lider = lider(), a = replica("A", 100L);
        assertThrows(IOException.class, () -> ArquivoCheck.analisar(lider, List.of(a, a), null));
        Files.writeString(lider.resolve("registos.log"), "isto não é um registo\n");
        Map<String, String> antes = snapshot();
        assertThrows(IOException.class, () -> ArquivoCheck.analisar(lider, List.of(a), null));
        assertEquals(antes, snapshot());
        Files.writeString(lider.resolve("registos.log"), "");
        Files.writeString(a.resolve("replica-info.txt"), "A;-1\n");
        assertThrows(IOException.class, () -> ArquivoCheck.analisar(lider, List.of(a), null));
        Files.writeString(a.resolve("replica-info.txt"), "A;100\n");
        Path falhas = pasta.resolve("falhas.txt");
        Files.writeString(falhas, "A;amanhã\n");
        assertThrows(IOException.class, () -> ArquivoCheck.analisar(lider, List.of(a), falhas));
    }
}

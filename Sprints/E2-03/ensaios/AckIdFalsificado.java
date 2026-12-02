package tpf;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/** Ensaio isolado: A autenticada envia um ACK cujo campo de identidade diz B. */
public class AckIdFalsificado {
    public static void main(String[] args) throws Exception {
        if (args.length != 0) throw new IllegalArgumentException("Uso: java tpf.AckIdFalsificado");
        Path pasta = Files.createTempDirectory("tpf-ack-id-ensaio-");
        Path selados = Files.createDirectory(pasta.resolve("selados"));
        byte[] bin = new byte[4_096];
        for (int i = 0; i < bin.length; i++) bin[i] = (byte) (i * 17 + 3);
        String chunk = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bin));
        Files.write(selados.resolve(chunk + ".bin"), bin);
        Files.writeString(selados.resolve(chunk + ".hdr"), "cabecalho do ensaio\n", StandardCharsets.UTF_8);

        BlockingQueue<String> stores = new LinkedBlockingQueue<>();
        try (EscritaReplicada escrita = new EscritaReplicada(pasta)) {
            escrita.iniciar((topico, mensagem) -> {
                if (!mensagem.startsWith("STORE;" + chunk + ";")) {
                    throw new IllegalStateException("STORE inesperado");
                }
                stores.add(topico.substring("tpf-r-".length()));
                return true;
            });
            for (String id : List.of("A", "B")) {
                escrita.receber(new PubSubHub.Publicacao(id, "HB;" + id + ";0;8000000", () -> true));
            }
            escrita.submeter(new ChunkSelado(chunk, 1, 1, bin.length));

            List<String> primeiraRonda = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                String replica = stores.poll(3, TimeUnit.SECONDS);
                if (replica == null) throw new AssertionError("STORE nao chegou as duas replicas");
                primeiraRonda.add(replica);
            }
            if (!Set.copyOf(primeiraRonda).equals(Set.of("A", "B"))) {
                throw new AssertionError("Candidatas inesperadas: " + primeiraRonda);
            }

            // O primeiro ID e o da sessao autenticada; o ID dentro do ACK e falso.
            escrita.receber(new PubSubHub.Publicacao("A", "ACK;B;" + chunk + ";" + chunk, () -> true));
            aguardarEvento(pasta, ";ACK-REJEITADO;" + chunk + " A identidade-incompativel");
            Set<String> aposFalsificacao = new Catalog(pasta).copias(chunk);
            if (!aposFalsificacao.isEmpty()) throw new AssertionError("ACK falsificado alterou o catalogo");

            for (String id : List.of("A", "B")) {
                escrita.receber(new PubSubHub.Publicacao(id, "ACK;" + id + ";" + chunk + ";" + chunk, () -> true));
            }
            aguardarCopias(pasta, chunk, Set.of("A", "B"));
            EntradaCatalogo entrada = new Catalog(pasta).snapshot().get(0);
            if (entrada.estado() != EntradaCatalogo.Estado.DURAVEL) {
                throw new AssertionError("Dois ACK legitimos nao tornaram o chunk duravel");
            }

            System.out.println("STORE pendentes: " + primeiraRonda);
            System.out.println("ACK de A com campo id=B rejeitado: true");
            System.out.println("Copias apos ACK falsificado: " + aposFalsificacao);
            System.out.println("ACKs legitimos -> DURAVEL: true");
            System.out.println("Copias finais no catalogo: " + entrada.replicas());
            System.out.println("Eventos: " + pasta.resolve("eventos-lider.txt"));
        }
    }

    private static void aguardarEvento(Path pasta, String trecho) throws Exception {
        long fim = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.nanoTime() < fim) {
            Path eventos = pasta.resolve("eventos-lider.txt");
            if (Files.exists(eventos) && Files.readAllLines(eventos, StandardCharsets.UTF_8).stream()
                    .anyMatch(linha -> linha.contains(trecho))) return;
            Thread.sleep(10);
        }
        throw new AssertionError("ACK-REJEITADO por identidade incompativel nao foi registado");
    }

    private static void aguardarCopias(Path pasta, String chunk, Set<String> esperadas) throws Exception {
        long fim = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.nanoTime() < fim) {
            if (new Catalog(pasta).copias(chunk).equals(esperadas)) return;
            Thread.sleep(10);
        }
        throw new AssertionError("Os ACK legitimos nao atualizaram o catalogo");
    }
}

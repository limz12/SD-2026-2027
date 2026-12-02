package tpf;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** Ensaio isolado do lider com quatro replicas simuladas e um ACK de hash errado. */
public class AckHashInvalido {
    private static final BooleanSupplier AUTORIZADA = () -> true;

    public static void main(String[] args) throws Exception {
        if (args.length != 0) throw new IllegalArgumentException("Uso: java tpf.AckHashInvalido");
        System.setProperty("tpf.ackTimeout", "1200");
        Path pasta = Files.createTempDirectory("tpf-ack-hash-ensaio-");
        Path selados = Files.createDirectory(pasta.resolve("selados"));
        byte[] bin = new byte[4_096];
        for (int i = 0; i < bin.length; i++) bin[i] = (byte) (i * 13 + 19);
        String chunk = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bin));
        byte[] salt = new byte[32], nonce = new byte[12];
        new SecureRandom().nextBytes(salt);
        new SecureRandom().nextBytes(nonce);
        String hdr = "1;" + Base64.getEncoder().encodeToString(salt) + ";"
                + Base64.getEncoder().encodeToString(nonce) + "\n";
        Files.write(selados.resolve(chunk + ".bin"), bin);
        Files.writeString(selados.resolve(chunk + ".hdr"), hdr, StandardCharsets.UTF_8);

        BlockingQueue<String> stores = new LinkedBlockingQueue<>();
        try (EscritaReplicada escrita = new EscritaReplicada(pasta)) {
            escrita.iniciar((topico, mensagem) -> {
                if (!mensagem.startsWith("STORE;" + chunk + ";")) {
                    throw new IllegalStateException("STORE inesperado");
                }
                stores.add(topico.substring("tpf-r-".length()));
                return true;
            });
            for (String id : List.of("A", "B", "C", "D")) {
                escrita.receber(new PubSubHub.Publicacao(id, "HB;" + id + ";0;8000000", AUTORIZADA));
            }
            escrita.submeter(new ChunkSelado(chunk, 1, 1, bin.length));

            List<String> primeiraRonda = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                String id = stores.poll(3, TimeUnit.SECONDS);
                if (id == null) throw new AssertionError("A primeira ronda nao escolheu tres replicas");
                primeiraRonda.add(id);
            }
            if (new HashSet<>(primeiraRonda).size() != 3) throw new AssertionError("Candidata repetida");
            String incorreta = primeiraRonda.get(0);
            String hashErrado = "0".repeat(64);
            if (hashErrado.equals(chunk)) hashErrado = "f".repeat(64);
            escrita.receber(new PubSubHub.Publicacao(incorreta,
                    "ACK;" + incorreta + ";" + chunk + ";" + hashErrado, AUTORIZADA));
            for (String id : primeiraRonda.subList(1, 3)) {
                escrita.receber(new PubSubHub.Publicacao(id,
                        "ACK;" + id + ";" + chunk + ";" + chunk, AUTORIZADA));
            }

            aguardarCopias(pasta, chunk, 2, 1_000);
            EntradaCatalogo comDuas = new Catalog(pasta).snapshot().get(0);
            if (comDuas.estado() != EntradaCatalogo.Estado.DURAVEL
                    || comDuas.replicas().contains(incorreta)) {
                throw new AssertionError("ACK errado foi aceite ou faltou durabilidade com duas copias");
            }
            String quarta = stores.poll(5, TimeUnit.SECONDS);
            if (quarta == null || primeiraRonda.contains(quarta)) {
                throw new AssertionError("A segunda ronda nao escolheu a quarta replica");
            }
            escrita.receber(new PubSubHub.Publicacao(quarta,
                    "ACK;" + quarta + ";" + chunk + ";" + chunk, AUTORIZADA));
            aguardarCopias(pasta, chunk, 3, 1_000);

            List<String> eventos = Files.readAllLines(pasta.resolve("eventos-lider.txt"), StandardCharsets.UTF_8);
            boolean rejeitado = eventos.stream().anyMatch(l -> l.contains(";ACK-REJEITADO;" + chunk + " "
                    + incorreta + " hash-invalido"));
            boolean duravel = eventos.stream().anyMatch(l -> l.contains(";DURAVEL;" + chunk));
            boolean segundaRonda = eventos.stream().anyMatch(l -> l.contains(";RONDA;" + chunk + " 2"));
            if (!rejeitado || !duravel || !segundaRonda) {
                throw new AssertionError("Faltam eventos de rejeicao, durabilidade ou segunda ronda");
            }
            System.out.println("Primeira ronda: " + primeiraRonda);
            System.out.println("ACK com hash errado de " + incorreta + " rejeitado: " + rejeitado);
            System.out.println("Dois ACK validos -> DURAVEL: " + duravel);
            System.out.println("Segunda ronda -> quarta replica " + quarta + ": " + segundaRonda);
            System.out.println("Copias finais no catalogo: " + new Catalog(pasta).copias(chunk));
            System.out.println("Eventos: " + pasta.resolve("eventos-lider.txt"));
        }
    }

    private static void aguardarCopias(Path pasta, String chunk, int quantidade, long esperaMs) throws Exception {
        long fim = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(esperaMs);
        while (System.nanoTime() < fim) {
            if (new Catalog(pasta).copias(chunk).size() == quantidade) return;
            Thread.sleep(10);
        }
        throw new AssertionError("Nao chegaram " + quantidade + " ACK validos ao catalogo");
    }
}

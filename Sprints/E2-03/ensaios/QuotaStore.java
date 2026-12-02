package tpf;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Ensaio isolado: um hub local envia STORE diretamente a uma replica sem quota. */
public class QuotaStore {
    private static final String ID = "QTEST";
    private static final long QUOTA = 1_000;
    private static final String GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

    public static void main(String[] args) throws Exception {
        if (args.length != 0) throw new IllegalArgumentException("Uso: java QuotaStore.java");
        Path temporaria = Files.createTempDirectory("tpf-quota-ensaio-");
        Path pasta = Files.createDirectory(temporaria.resolve("dados-" + ID));
        Path eventos = temporaria.resolve("eventos-" + ID + ".txt");

        byte[] bin = new byte[4_096];
        for (int i = 0; i < bin.length; i++) bin[i] = (byte) (i * 31 + 7);
        String chunkId = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bin));
        byte[] salt = new byte[32], nonce = new byte[12];
        SecureRandom aleatorio = new SecureRandom();
        aleatorio.nextBytes(salt);
        aleatorio.nextBytes(nonce);
        String hdr = "1;" + Base64.getEncoder().encodeToString(salt) + ";"
                + Base64.getEncoder().encodeToString(nonce) + "\n";
        String store = "STORE;" + chunkId + ";"
                + Base64.getEncoder().encodeToString(hdr.getBytes(StandardCharsets.UTF_8)) + ";"
                + Base64.getEncoder().encodeToString(bin);

        CompletableFuture<Boolean> ackRecebido = new CompletableFuture<>();
        try (ServerSocket servidor = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            Thread hub = new Thread(() -> {
                try (Socket ligacao = servidor.accept()) {
                    ackRecebido.complete(executarHub(ligacao, store));
                } catch (Exception e) {
                    ackRecebido.completeExceptionally(e);
                }
            }, "tpf-hub-quota-ensaio");
            hub.setDaemon(true);
            hub.start();

            URI url = URI.create("ws://127.0.0.1:" + servidor.getLocalPort());
            ReplicaService replica = new ReplicaService(ID, url, QUOTA, pasta);
            HttpClient cliente = HttpClient.newHttpClient();
            Thread tarefa = new Thread(() -> {
                try {
                    replica.executar(null, cliente::newWebSocketBuilder);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "tpf-replica-quota-ensaio");
            tarefa.setDaemon(true);
            tarefa.start();

            try {
                boolean ack = ackRecebido.get(18, TimeUnit.SECONDS);
                List<String> linhas = Files.readAllLines(eventos, StandardCharsets.UTF_8);
                boolean quotaRegistada = linhas.stream().anyMatch(l -> l.contains(";QUOTA;" + chunkId + " "));
                boolean ficheiroCriado = Files.exists(pasta.resolve(chunkId + ".bin"));
                System.out.println("STORE enviado: " + bin.length + " bytes; quota: " + QUOTA + " bytes");
                System.out.println("Evento QUOTA: " + quotaRegistada);
                System.out.println("ACK recebido pelo hub: " + ack);
                System.out.println(".bin criado: " + ficheiroCriado);
                System.out.println("Eventos: " + eventos);
                if (!quotaRegistada || ack || ficheiroCriado) {
                    throw new AssertionError("Falhou a rejeicao de STORE por quota");
                }
            } finally {
                tarefa.interrupt();
                tarefa.join(2_000);
            }
        }
    }

    private static boolean executarHub(Socket ligacao, String store) throws Exception {
        ligacao.setSoTimeout(8_000);
        InputStream entrada = ligacao.getInputStream();
        OutputStream saida = ligacao.getOutputStream();
        String pedido = linhaHttp(entrada);
        if (!pedido.startsWith("GET ")) throw new IOException("Pedido WebSocket ausente");
        String chave = null;
        for (String linha; !(linha = linhaHttp(entrada)).isEmpty();) {
            if (linha.regionMatches(true, 0, "Sec-WebSocket-Key:", 0, 18)) {
                chave = linha.substring(18).trim();
            }
        }
        if (chave == null) throw new IOException("Sec-WebSocket-Key ausente");
        String aceitar = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1")
                .digest((chave + GUID).getBytes(StandardCharsets.US_ASCII)));
        saida.write(("HTTP/1.1 101 Switching Protocols\r\n"
                + "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                + "Sec-WebSocket-Accept: " + aceitar + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
        saida.flush();

        String ola = receberTexto(entrada);
        if (!ola.equals("OLA;" + ID)) throw new IOException("OLA inesperado");
        byte[] desafio = new byte[32];
        new SecureRandom().nextBytes(desafio);
        enviarTexto(saida, "DESAFIO;" + Base64.getEncoder().encodeToString(desafio));
        if (!receberTexto(entrada).startsWith("PROVA;" + ID + ";")) {
            throw new IOException("PROVA inesperada");
        }
        // A autenticacao nao e objeto deste ensaio; o hub isolado confirma-a.
        enviarTexto(saida, "AUTENTICADO;" + ID);
        boolean subscrita = false;
        while (true) {
            String mensagem = receberTexto(entrada);
            if (mensagem.equals("SUB;tpf-r-" + ID)) subscrita = true;
            if (mensagem.startsWith("PUB;tpf-lider;INVENTARIO;" + ID + ";")) {
                if (!subscrita) throw new IOException("STORE antes de SUB");
                break;
            }
        }
        enviarTexto(saida, store);

        ligacao.setSoTimeout(3_000);
        long fim = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < fim) {
            try {
                String mensagem = receberTexto(entrada);
                if (mensagem.startsWith("PUB;tpf-lider;ACK;")) return true;
            } catch (SocketTimeoutException e) {
                break;
            }
        }
        return false;
    }

    private static String linhaHttp(InputStream entrada) throws IOException {
        ByteArrayOutputStream linha = new ByteArrayOutputStream();
        int anterior = -1;
        while (true) {
            int atual = entrada.read();
            if (atual < 0 || linha.size() > 8_192) throw new IOException("Cabecalho HTTP incompleto");
            if (anterior == '\r' && atual == '\n') {
                byte[] bytes = linha.toByteArray();
                return new String(bytes, 0, bytes.length - 1, StandardCharsets.US_ASCII);
            }
            linha.write(atual);
            anterior = atual;
        }
    }

    private static String receberTexto(InputStream entrada) throws IOException {
        int primeiro = entrada.read(), segundo = entrada.read();
        if (primeiro < 0 || segundo < 0) throw new IOException("Ligacao WebSocket terminada");
        int tipo = primeiro & 15;
        if (tipo != 1 || (segundo & 128) == 0) throw new IOException("Trama de texto mascarada esperada");
        long comprimento = segundo & 127;
        if (comprimento == 126) comprimento = (entrada.read() << 8) | entrada.read();
        else if (comprimento == 127) {
            comprimento = 0;
            for (int i = 0; i < 8; i++) comprimento = (comprimento << 8) | entrada.read();
        }
        if (comprimento < 0 || comprimento > 1_000_000) throw new IOException("Trama demasiado grande");
        byte[] mascara = entrada.readNBytes(4), dados = entrada.readNBytes((int) comprimento);
        if (mascara.length != 4 || dados.length != comprimento) throw new IOException("Trama incompleta");
        for (int i = 0; i < dados.length; i++) dados[i] ^= mascara[i % 4];
        return new String(dados, StandardCharsets.UTF_8);
    }

    private static void enviarTexto(OutputStream saida, String mensagem) throws IOException {
        byte[] dados = mensagem.getBytes(StandardCharsets.UTF_8);
        saida.write(0x81);
        if (dados.length < 126) saida.write(dados.length);
        else if (dados.length < 65_536) {
            saida.write(126);
            saida.write(dados.length >>> 8);
            saida.write(dados.length);
        } else throw new IOException("STORE demasiado grande para o ensaio");
        saida.write(dados);
        saida.flush();
    }
}

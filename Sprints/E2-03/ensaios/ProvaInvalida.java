import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;
import java.util.Scanner;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/** Ensaio isolado: assina o desafio com uma chave diferente da anunciada. */
public class ProvaInvalida {
    private static class Respostas implements WebSocket.Listener {
        private final BlockingQueue<String> mensagens = new LinkedBlockingQueue<>();
        private final StringBuilder parcial = new StringBuilder();

        @Override
        public void onOpen(WebSocket socket) {
            socket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket socket, CharSequence texto, boolean ultimaParte) {
            parcial.append(texto);
            if (ultimaParte) {
                mensagens.add(parcial.toString());
                parcial.setLength(0);
            }
            socket.request(1);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<?> onClose(WebSocket socket, int codigo, String motivo) {
            mensagens.add("FECHO;" + codigo + ";" + motivo);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void onError(WebSocket socket, Throwable erro) {
            mensagens.add("ERRO;" + erro.getClass().getSimpleName());
        }

        String receber() throws InterruptedException {
            String mensagem = mensagens.poll(8, TimeUnit.SECONDS);
            if (mensagem == null) throw new IllegalStateException("Sem resposta do hub em 8 segundos");
            return mensagem;
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1 || args.length > 2 || !args[0].matches("[A-Za-z0-9_-]+")
                || (args.length == 2 && !args[1].equals("novo"))) {
            throw new IllegalArgumentException("Uso: java ProvaInvalida.java <id> [novo]");
        }

        String id = args[0];
        boolean novo = args.length == 2;
        String token = null;
        if (novo) {
            try (Scanner entrada = new Scanner(System.in, StandardCharsets.UTF_8)) {
                token = entrada.nextLine().trim();
            }
            if (token.isEmpty()) throw new IllegalArgumentException("Token em falta");
        }

        KeyPairGenerator gerador = KeyPairGenerator.getInstance("Ed25519");
        KeyPair anunciada = gerador.generateKeyPair();
        KeyPair diferente = gerador.generateKeyPair();
        Respostas respostas = new Respostas();
        WebSocket socket = HttpClient.newHttpClient().newWebSocketBuilder()
                .buildAsync(URI.create("ws://127.0.0.1:8765"), respostas)
                .get(8, TimeUnit.SECONDS);
        try {
            String ola = novo
                    ? "OLA;" + id + ";" + Base64.getEncoder().encodeToString(anunciada.getPublic().getEncoded()) + ";" + token
                    : "OLA;" + id;
            token = null;
            socket.sendText(ola, true).join();
            String desafio = respostas.receber();
            if (!desafio.startsWith("DESAFIO;")) {
                System.out.println("Resposta ao OLA: " + desafio);
                return;
            }
            String nonce = desafio.substring("DESAFIO;".length());
            System.out.println("DESAFIO recebido; a assinar com outra chave privada.");
            Signature assinatura = Signature.getInstance("Ed25519");
            assinatura.initSign(diferente.getPrivate());
            assinatura.update(("tpf-registo|" + id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
            socket.sendText("PROVA;" + id + ";" + Base64.getEncoder().encodeToString(assinatura.sign()), true).join();
            System.out.println("Resposta a PROVA: " + respostas.receber());
        } finally {
            socket.abort();
        }
    }
}

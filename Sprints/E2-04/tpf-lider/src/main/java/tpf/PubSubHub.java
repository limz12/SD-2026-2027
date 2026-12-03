package tpf;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

import org.java_websocket.WebSocket;
import org.java_websocket.exceptions.WebsocketNotConnectedException;
import org.java_websocket.framing.CloseFrame;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

/** Autentica as ligações das réplicas e encaminha as suas publicações. */
public final class PubSubHub extends WebSocketServer {
    private enum Estado { NOVA, DESAFIADA, AUTENTICADA }

    private static final class Sessao {
        private Estado estado = Estado.NOVA;
        private String id;
        private Desafio desafio;
        private ChaveRegistada autorizacao;
    }

    private static final class ChaveRegistada {
        private final PublicKey chave;
        private volatile boolean revogada;

        private ChaveRegistada(PublicKey chave) {
            this.chave = chave;
        }
    }

    private record Desafio(String nonce, PublicKey chave, String token) { }
    record Publicacao(String id, String mensagem, BooleanSupplier autorizada) { }

    private static final class ProtocoloInvalido extends Exception {
        private ProtocoloInvalido(String mensagem) {
            super(mensagem);
        }
    }

    // O mesmo bloqueio protege as sessões, as subscrições, os tokens e o registo em disco.
    private final Object lock = new Object();
    private final Map<WebSocket, Sessao> ligacoes = new HashMap<>();
    private final Map<String, Set<WebSocket>> subscricoes = new HashMap<>();
    private final Map<String, Long> tokens = new HashMap<>();
    private final Map<String, ChaveRegistada> replicas = new TreeMap<>();

    private final Path ficheiroReplicas;
    private final Path eventos;
    private final Consumer<Publicacao> receberPublicacao;
    private final LongSupplier relogioNanos;
    private final long validadeTokenNanos = TimeUnit.MILLISECONDS.toNanos(Wire.TOKEN_VALIDADE_MS);
    private final SecureRandom aleatorio = new SecureRandom();
    private final CompletableFuture<Void> iniciado = new CompletableFuture<>();

    PubSubHub(Path pastaDados, Consumer<Publicacao> receberPublicacao) throws IOException {
        this(new InetSocketAddress(Wire.PORTO), pastaDados, receberPublicacao, System::nanoTime);
    }

    PubSubHub(InetSocketAddress endereco, Path pastaDados, Consumer<Publicacao> receberPublicacao,
              LongSupplier relogioNanos) throws IOException {
        super(endereco);
        this.receberPublicacao = Objects.requireNonNull(receberPublicacao);
        this.relogioNanos = Objects.requireNonNull(relogioNanos);
        Path pasta = Files.createDirectories(pastaDados.toAbsolutePath());
        ficheiroReplicas = pasta.resolve("replicas.txt");
        eventos = pasta.resolve("eventos-lider.txt");
        carregarReplicas();
    }

    /** Cria um token de uso único para a operação administrativa de registo. */
    public String gerarToken() {
        synchronized (lock) {
            long agora = relogioNanos.getAsLong();
            tokens.values().removeIf(emissao -> tokenExpirou(emissao, agora));
            String token;
            do {
                token = Base64.getUrlEncoder().withoutPadding().encodeToString(bytesAleatorios());
            } while (tokens.putIfAbsent(token, agora) != null);
            return token;
        }
    }

    Set<String> idsRegistados() {
        synchronized (lock) {
            return Set.copyOf(replicas.keySet());
        }
    }

    boolean revogar(String id) throws IOException {
        List<WebSocket> revogadas;
        synchronized (lock) {
            ChaveRegistada autorizacao = replicas.get(id);
            if (autorizacao == null) return false;

            Map<String, ChaveRegistada> atualizadas = new TreeMap<>(replicas);
            atualizadas.remove(id);
            gravarReplicas(atualizadas);
            autorizacao.revogada = true;
            replicas.remove(id);
            revogadas = ligacoes.entrySet().stream()
                    .filter(entrada -> id.equals(entrada.getValue().id))
                    .map(Map.Entry::getKey).toList();
            revogadas.forEach(this::removerLigacao);
        }
        for (WebSocket ligacao : revogadas) {
            try {
                ligacao.close(CloseFrame.POLICY_VALIDATION, "Chave da réplica revogada");
            } catch (RuntimeException e) {
                registarErro("Falha ao fechar ligação revogada de " + id + " " + e.getClass().getSimpleName());
            }
        }
        return true;
    }

    public void arrancar() throws IOException, InterruptedException {
        start();
        try {
            iniciado.get(5, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            throw new IOException("Não foi possível iniciar o hub WebSocket", e.getCause());
        } catch (TimeoutException e) {
            throw new IOException("Tempo de arranque do hub WebSocket esgotado", e);
        }
    }

    /** Devolve true se a publicação foi enfileirada para pelo menos uma ligação subscrita. */
    public boolean publish(String topico, String mensagem) {
        boolean enviado = false;
        synchronized (lock) {
            for (WebSocket destino : subscricoes.getOrDefault(topico, Set.of())) {
                if (destino.isOpen()) {
                    try {
                        destino.send(mensagem);
                        enviado = true;
                    } catch (WebsocketNotConnectedException ignored) {
                        // A ligação pode fechar entre isOpen e send; onClose limpa a subscrição.
                    }
                }
            }
        }
        return enviado;
    }

    @Override
    public void onOpen(WebSocket ligacao, ClientHandshake handshake) {
        synchronized (lock) {
            ligacoes.put(ligacao, new Sessao());
        }
    }

    @Override
    public void onMessage(WebSocket ligacao, String texto) {
        try {
            MensagemWire mensagem = descodificar(texto);
            Publicacao publicacao;
            synchronized (lock) {
                Sessao sessao = ligacoes.get(ligacao);
                if (sessao == null || !ligacao.isOpen()) return;

                publicacao = switch (sessao.estado) {
                    case NOVA -> {
                        iniciarDesafio(ligacao, sessao, mensagem);
                        yield null;
                    }
                    case DESAFIADA -> {
                        verificarProva(ligacao, sessao, mensagem);
                        yield null;
                    }
                    case AUTENTICADA -> encaminhar(ligacao, sessao, mensagem);
                };
            }
            if (publicacao != null) {
                receberPublicacao.accept(publicacao);
            }
        } catch (ProtocoloInvalido e) {
            encerrarComErro(ligacao, CloseFrame.POLICY_VALIDATION, e.getMessage());
        } catch (IOException e) {
            encerrarComErro(ligacao, CloseFrame.UNEXPECTED_CONDITION, "Falha ao atualizar replicas.txt");
        } catch (WebsocketNotConnectedException e) {
            removerLigacao(ligacao);
        } catch (RuntimeException e) {
            onError(ligacao, e);
        }
    }

    @Override
    public void onMessage(WebSocket ligacao, ByteBuffer mensagem) {
        encerrarComErro(ligacao, CloseFrame.POLICY_VALIDATION, "O protocolo utiliza tramas de texto");
    }

    @Override
    public void onClose(WebSocket ligacao, int codigo, String motivo, boolean remoto) {
        removerLigacao(ligacao);
    }

    @Override
    public void onError(WebSocket ligacao, Exception erro) {
        if (ligacao == null) iniciado.completeExceptionally(erro);
        registarErro("WebSocket " + erro.getClass().getSimpleName());
    }

    @Override
    public void onStart() {
        iniciado.complete(null);
    }

    private static MensagemWire descodificar(String texto) throws ProtocoloInvalido {
        try {
            return MensagemWire.decode(texto);
        } catch (IllegalArgumentException e) {
            throw new ProtocoloInvalido("Mensagem WebSocket inválida");
        }
    }

    private void iniciarDesafio(WebSocket ligacao, Sessao sessao, MensagemWire mensagem)
            throws ProtocoloInvalido {
        if (mensagem.tipo() != MensagemWire.Tipo.OLA) {
            throw new ProtocoloInvalido("Esperava OLA numa ligação nova");
        }
        List<String> campos = mensagem.campos();
        String id = campos.get(0);
        if (!idValido(id)) throw new ProtocoloInvalido("Identificador de réplica inválido");

        ChaveRegistada registada = replicas.get(id);
        PublicKey chave;
        String token = null;
        if (campos.size() == 1) {
            if (registada == null) throw new ProtocoloInvalido("Réplica por registar");
            chave = registada.chave;
        } else {
            if (registada != null) throw new ProtocoloInvalido("Réplica já registada; usar OLA com o ID");
            token = campos.get(2);
            validarToken(token);
            try {
                chave = lerChavePublica(campos.get(1));
            } catch (GeneralSecurityException | IllegalArgumentException e) {
                throw new ProtocoloInvalido("Chave pública Ed25519 inválida");
            }
        }

        String nonce = Base64.getEncoder().encodeToString(bytesAleatorios());
        sessao.id = id;
        sessao.desafio = new Desafio(nonce, chave, token);
        sessao.estado = Estado.DESAFIADA;
        ligacao.send(new MensagemWire(MensagemWire.Tipo.DESAFIO, List.of(nonce)).encode());
    }

    private void verificarProva(WebSocket ligacao, Sessao sessao, MensagemWire mensagem)
            throws IOException, ProtocoloInvalido {
        Desafio desafio = sessao.desafio;
        sessao.desafio = null;
        if (mensagem.tipo() != MensagemWire.Tipo.PROVA || desafio == null) {
            throw new ProtocoloInvalido("Esperava PROVA para o desafio desta ligação");
        }
        if (!sessao.id.equals(mensagem.campos().get(0))) {
            throw new ProtocoloInvalido("ID da PROVA difere do ID do OLA");
        }

        try {
            byte[] assinatura = Base64.getDecoder().decode(mensagem.campos().get(1));
            Signature verificador = Signature.getInstance("Ed25519");
            verificador.initVerify(desafio.chave());
            String texto = "tpf-registo|" + sessao.id + "|" + desafio.nonce();
            verificador.update(texto.getBytes(StandardCharsets.UTF_8));
            if (!verificador.verify(assinatura)) throw new ProtocoloInvalido("PROVA Ed25519 inválida");
        } catch (GeneralSecurityException | IllegalArgumentException e) {
            throw new ProtocoloInvalido("PROVA Ed25519 inválida");
        }

        if (desafio.token() != null) {
            validarToken(desafio.token());
            if (replicas.containsKey(sessao.id)) {
                throw new ProtocoloInvalido("Réplica registada por outra ligação");
            }
            ChaveRegistada registada = new ChaveRegistada(desafio.chave());
            Map<String, ChaveRegistada> atualizadas = new TreeMap<>(replicas);
            atualizadas.put(sessao.id, registada);
            gravarReplicas(atualizadas);
            replicas.put(sessao.id, registada);
            tokens.remove(desafio.token());
        }
        sessao.autorizacao = replicas.get(sessao.id);
        sessao.estado = Estado.AUTENTICADA;
        // Para uma identidade nova, replicas.txt já foi publicado antes desta resposta.
        ligacao.send(new MensagemWire(MensagemWire.Tipo.AUTENTICADO, List.of(sessao.id)).encode());
    }

    private Publicacao encaminhar(WebSocket ligacao, Sessao sessao, MensagemWire mensagem)
            throws ProtocoloInvalido {
        if (mensagem.tipo() == MensagemWire.Tipo.SUB) {
            String topico = mensagem.campos().get(0);
            if (!topico.equals(Wire.TOPICO_CTL) && !topico.equals(Wire.topicReplica(sessao.id))) {
                throw new ProtocoloInvalido("Tópico de subscrição não autorizado");
            }
            subscricoes.computeIfAbsent(topico, ignorado -> new HashSet<>()).add(ligacao);
            return null;
        }
        if (mensagem.tipo() == MensagemWire.Tipo.PUB) {
            if (!mensagem.campos().get(0).equals(Wire.TOPICO_LIDER)) {
                throw new ProtocoloInvalido("Tópico de publicação não autorizado");
            }
            ChaveRegistada autorizacao = sessao.autorizacao;
            MensagemWire corpo = descodificar(mensagem.campos().get(1));
            try {
                corpo.validarPublicacaoReplica(sessao.id);
            } catch (IllegalArgumentException e) {
                throw new ProtocoloInvalido(e.getMessage());
            }
            return new Publicacao(sessao.id, mensagem.campos().get(1), () -> !autorizacao.revogada);
        }
        throw new ProtocoloInvalido("A ligação autenticada aceita apenas SUB ou PUB");
    }

    private void validarToken(String token) throws ProtocoloInvalido {
        Long emissao = tokens.get(token);
        if (emissao == null) throw new ProtocoloInvalido("Token desconhecido ou já utilizado");
        if (tokenExpirou(emissao, relogioNanos.getAsLong())) {
            tokens.remove(token);
            throw new ProtocoloInvalido("Token expirado");
        }
    }

    private boolean tokenExpirou(long emissao, long agora) {
        return agora - emissao >= validadeTokenNanos;
    }

    private byte[] bytesAleatorios() {
        byte[] bytes = new byte[32];
        aleatorio.nextBytes(bytes);
        return bytes;
    }

    private void carregarReplicas() throws IOException {
        if (Files.notExists(ficheiroReplicas)) return;
        int numero = 0;
        for (String linha : Files.readAllLines(ficheiroReplicas, StandardCharsets.UTF_8)) {
            numero++;
            String[] campos = linha.split(";", -1);
            try {
                if (campos.length != 2 || !idValido(campos[0])) throw new IllegalArgumentException();
                if (replicas.putIfAbsent(campos[0], new ChaveRegistada(lerChavePublica(campos[1]))) != null) {
                    throw new IllegalArgumentException();
                }
            } catch (GeneralSecurityException | IllegalArgumentException e) {
                throw new IOException("Entrada inválida em replicas.txt na linha " + numero, e);
            }
        }
    }

    private void gravarReplicas(Map<String, ChaveRegistada> atualizadas) throws IOException {
        StringBuilder texto = new StringBuilder();
        atualizadas.forEach((id, chave) -> texto.append(id).append(';')
                .append(Base64.getEncoder().encodeToString(chave.chave.getEncoded())).append('\n'));

        Path temporario = Files.createTempFile(ficheiroReplicas.getParent(), "replicas-", ".tmp");
        try {
            Files.writeString(temporario, texto, StandardCharsets.UTF_8, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.SYNC);
            Files.move(temporario, ficheiroReplicas, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            try {
                Files.deleteIfExists(temporario);
            } catch (IOException limpeza) {
                e.addSuppressed(limpeza);
            }
            throw e;
        }
    }

    private static PublicKey lerChavePublica(String chaveB64) throws GeneralSecurityException {
        byte[] bytes = Base64.getDecoder().decode(chaveB64);
        return KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(bytes));
    }

    private static boolean idValido(String id) {
        return !id.isBlank() && id.indexOf(';') < 0 && id.indexOf(',') < 0
                && id.codePoints().noneMatch(Character::isISOControl);
    }

    private void encerrarComErro(WebSocket ligacao, int codigo, String motivo) {
        removerLigacao(ligacao);
        registarErro(motivo);
        ligacao.close(codigo, motivo);
    }

    private void removerLigacao(WebSocket ligacao) {
        synchronized (lock) {
            Sessao removida = ligacoes.remove(ligacao);
            if (removida == null || removida.estado != Estado.AUTENTICADA) return;
            removerSubscricao(Wire.TOPICO_CTL, ligacao);
            removerSubscricao(Wire.topicReplica(removida.id), ligacao);
        }
    }

    private void removerSubscricao(String topico, WebSocket ligacao) {
        Set<WebSocket> destinos = subscricoes.get(topico);
        if (destinos != null && destinos.remove(ligacao) && destinos.isEmpty()) {
            subscricoes.remove(topico);
        }
    }

    private void registarErro(String motivo) {
        try {
            EventosLider.registar(eventos, "ERRO", motivo);
        } catch (IOException e) {
            System.err.println("ERRO no hub: " + motivo + " (falha ao escrever eventos-lider.txt: " + e + ")");
        }
    }
}

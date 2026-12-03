package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Desafios pre-calculados; o consumo e persistido antes de enviar POSSE?. */
public final class DesafiosPosse {
    public record Desafio(String chunkId, int inicio, int comprimento, String nonce, String esperado) {
        String chave() { return chunkId + ";" + nonce; }
        String linha() { return chunkId + ";" + inicio + ";" + comprimento + ";" + nonce + ";" + esperado; }
    }
    private final Path ficheiro;
    private final Path consumidos;
    private final Map<String, List<Desafio>> desafios = new LinkedHashMap<>();
    private final Set<String> usados = new HashSet<>();
    private final SecureRandom random = new SecureRandom();

    public DesafiosPosse(Path dados) throws IOException {
        ficheiro = dados.resolve("desafios.txt");
        consumidos = dados.resolve("desafios-usados.txt");
        if (Files.exists(ficheiro)) {
            for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
                try {
                    String[] c = linha.split(";", -1);
                    if (c.length != 5 || !c[0].matches("[0-9a-f]{64}") || !c[4].matches("[0-9a-f]{64}"))
                        throw new IllegalArgumentException();
                    int inicio = Integer.parseInt(c[1]), comprimento = Integer.parseInt(c[2]);
                    if (inicio < 0 || comprimento <= 0 || Base64.getDecoder().decode(c[3]).length != 32)
                        throw new IllegalArgumentException();
                    Desafio d = new Desafio(c[0], inicio, comprimento, c[3], c[4]);
                    List<Desafio> lista = desafios.computeIfAbsent(c[0], ignorado -> new ArrayList<>());
                    if (lista.stream().anyMatch(a -> a.nonce().equals(d.nonce())) || lista.size() >= Wire.DESAFIOS_POR_CHUNK)
                        throw new IllegalArgumentException();
                    lista.add(d);
                } catch (IllegalArgumentException e) { throw new IOException("Entrada invalida em desafios.txt", e); }
            }
        }
        if (Files.exists(consumidos)) {
            for (String linha : Files.readAllLines(consumidos, StandardCharsets.UTF_8)) {
                String[] c = linha.split(";", -1);
                if (c.length != 2 || !c[0].matches("[0-9a-f]{64}")) throw new IOException("Desafio usado invalido");
                try {
                    if (Base64.getDecoder().decode(c[1]).length != 32) throw new IllegalArgumentException();
                } catch (IllegalArgumentException e) { throw new IOException("Nonce usado invalido", e); }
                usados.add(linha);
            }
        }
    }

    public synchronized void preparar(Sealed chunk) throws IOException {
        if (desafios.containsKey(chunk.id())) return;
        byte[] bytes = chunk.ciphertext();
        try {
            if (bytes.length == 0 || !ChunkCrypto.hash(bytes).equals(chunk.id()))
                throw new IOException("Chunk invalido para pre-calculo de posse");
            List<Desafio> novos = new ArrayList<>();
            int comprimento = Math.min(Wire.DESAFIO_BYTES, bytes.length);
            for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
                int inicio = random.nextInt(bytes.length - comprimento + 1);
                byte[] nonce = new byte[32]; random.nextBytes(nonce);
                MessageDigest hash = MessageDigest.getInstance("SHA-256");
                hash.update(nonce); hash.update(bytes, inicio, comprimento);
                novos.add(new Desafio(chunk.id(), inicio, comprimento, Base64.getEncoder().encodeToString(nonce),
                    java.util.HexFormat.of().formatHex(hash.digest())));
            }
            Map<String, List<Desafio>> atualizado = new LinkedHashMap<>(desafios);
            atualizado.put(chunk.id(), novos);
            StringBuilder texto = new StringBuilder();
            atualizado.values().forEach(lista -> lista.forEach(d -> texto.append(d.linha()).append('\n')));
            gravar(ficheiro, texto.toString());
            desafios.put(chunk.id(), novos);
        } catch (GeneralSecurityException e) { throw new IOException("SHA-256 indisponivel", e); }
    }

    public synchronized boolean temDisponiveis(String chunkId) {
        return desafios.getOrDefault(chunkId, List.of()).stream().anyMatch(d -> !usados.contains(d.chave()));
    }

    public synchronized Desafio consumir(String chunkId) throws IOException {
        Desafio escolhido = desafios.getOrDefault(chunkId, List.of()).stream()
            .filter(d -> !usados.contains(d.chave())).findFirst().orElse(null);
        if (escolhido == null) return null;
        Set<String> atualizado = new HashSet<>(usados); atualizado.add(escolhido.chave());
        gravar(consumidos, String.join("\n", atualizado.stream().sorted().toList()) + "\n");
        usados.add(escolhido.chave());
        return escolhido;
    }

    private static void gravar(Path destino, String texto) throws IOException {
        Path tmp = Files.createTempFile(destino.getParent(), "desafios-", ".tmp");
        try {
            Files.writeString(tmp, texto, StandardCharsets.UTF_8, StandardOpenOption.WRITE, StandardOpenOption.SYNC);
            Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            try { Files.deleteIfExists(tmp); } catch (IOException extra) { e.addSuppressed(extra); }
            throw e;
        }
    }
}

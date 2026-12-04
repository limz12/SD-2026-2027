package tpf;

import java.io.IOException;
import java.net.ProtocolException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.regex.Pattern;

/** Guarda chunks opacos. Usado pela thread que processa as mensagens da réplica. */
final class ArmazemReplica {
    enum Resultado { GUARDADO, EXISTENTE, QUOTA }

    private static final Pattern FORMATO_ID = Pattern.compile("[0-9a-f]{64}");
    private final Path pasta;
    private final long quota;
    private long usados;
    private int versaoManifesto;

    ArmazemReplica(Path pasta, long quota) throws IOException {
        this.pasta = pasta;
        this.quota = quota;
        for (Path bin : ficheirosBin()) {
            usados = Math.addExact(usados, Files.size(bin));
        }
        Path versao = pasta.resolve("manifesto.version");
        if (Files.exists(versao, LinkOption.NOFOLLOW_LINKS)) {
            versaoManifesto = Integer.parseInt(Files.readString(versao, StandardCharsets.UTF_8).strip());
        }
    }

    long usados() {
        return usados;
    }

    List<String> inventario() throws IOException {
        return ficheirosBin().stream().map(Path::getFileName).map(Path::toString)
                .map(nome -> nome.substring(0, nome.length() - ".bin".length()))
                .filter(id -> FORMATO_ID.matcher(id).matches())
                .filter(id -> Files.isRegularFile(pasta.resolve(id + ".hdr"), LinkOption.NOFOLLOW_LINKS))
                .sorted().toList();
    }

    int versaoManifesto() { return versaoManifesto; }

    byte[] lerChunk(String id) throws IOException {
        if (!FORMATO_ID.matcher(id).matches()) throw new ProtocolException("Identificador de chunk inválido");
        Path bin = pasta.resolve(id + ".bin");
        if (!Files.isRegularFile(bin, LinkOption.NOFOLLOW_LINKS)) throw new IOException("Chunk inexistente");
        return Files.readAllBytes(bin);
    }

    byte[] lerCabecalho(String id) throws IOException {
        if (!FORMATO_ID.matcher(id).matches()) throw new ProtocolException("Identificador de chunk inválido");
        Path hdr = pasta.resolve(id + ".hdr");
        if (!Files.isRegularFile(hdr, LinkOption.NOFOLLOW_LINKS)) throw new IOException("Cabeçalho inexistente");
        return Files.readAllBytes(hdr);
    }

    void remover(String id) throws IOException {
        if (!FORMATO_ID.matcher(id).matches()) throw new ProtocolException("Identificador de chunk inválido");
        Path bin = pasta.resolve(id + ".bin");
        Path hdr = pasta.resolve(id + ".hdr");
        long tamanho = Files.isRegularFile(bin, LinkOption.NOFOLLOW_LINKS) ? Files.size(bin) : 0;
        Files.deleteIfExists(hdr);
        Files.deleteIfExists(bin);
        usados = Math.max(0, usados - tamanho);
    }

    boolean guardarManifesto(int versao, byte[] dados) throws IOException {
        if (versao <= versaoManifesto) return false;
        gravarAtomico(pasta.resolve("manifesto.bin"), dados);
        Path hdr = pasta.resolve("manifesto.hdr");
        gravarAtomico(pasta.resolve("manifesto.version"), Integer.toString(versao).getBytes(StandardCharsets.UTF_8));
        versaoManifesto = versao;
        return true;
    }

    boolean guardarManifesto(int versao, String chunkId, String versaoChave, String salt,
                             String nonce, byte[] dados) throws IOException {
        if (versao <= versaoManifesto) return false;
        gravarAtomico(pasta.resolve("manifesto.bin"), dados);
        gravarAtomico(pasta.resolve("manifesto.hdr"),
                (chunkId + ";" + versaoChave + ";" + salt + ";" + nonce).getBytes(StandardCharsets.UTF_8));
        gravarAtomico(pasta.resolve("manifesto.version"),
                Integer.toString(versao).getBytes(StandardCharsets.UTF_8));
        versaoManifesto = versao;
        return true;
    }

    byte[] lerManifesto() throws IOException {
        Path manifesto = pasta.resolve("manifesto.bin");
        return Files.isRegularFile(manifesto, LinkOption.NOFOLLOW_LINKS) ? Files.readAllBytes(manifesto) : null;
    }

    String lerCabecalhoManifesto() throws IOException {
        Path hdr = pasta.resolve("manifesto.hdr");
        return Files.isRegularFile(hdr, LinkOption.NOFOLLOW_LINKS)
                ? Files.readString(hdr, StandardCharsets.UTF_8).strip() : null;
    }


    Resultado guardar(String id, String hdrB64, String binB64) throws IOException {
        if (!FORMATO_ID.matcher(id).matches()) throw new ProtocolException("Identificador de chunk inválido");
        Path bin = pasta.resolve(id + ".bin");
        Path hdr = pasta.resolve(id + ".hdr");
        boolean binExiste = existeFicheiro(bin);
        byte[] dados = descodificar(binB64);
        if (!binExiste && dados.length > quota - usados) return Resultado.QUOTA;
        if (!hash(dados).equals(id)) throw new ProtocolException("SHA-256 do STORE difere do chunkId");
        byte[] cabecalho = descodificar(hdrB64);
        boolean hdrExiste = existeFicheiro(hdr);

        if (binExiste) {
            if (!Arrays.equals(Files.readAllBytes(bin), dados)) {
                throw new IOException("O .bin existente difere da cópia recebida");
            }
            if (!hdrExiste) {
                gravarAtomico(hdr, cabecalho);
            } else if (!Arrays.equals(Files.readAllBytes(hdr), cabecalho)) {
                throw new IOException("O cabeçalho existente difere da cópia recebida");
            }
            return Resultado.EXISTENTE;
        }

        // O .bin é publicado por último. Um .hdr isolado fica fora do inventário.
        gravarAtomico(hdr, cabecalho);
        gravarAtomico(bin, dados);
        usados += dados.length;
        return Resultado.GUARDADO;
    }

    private List<Path> ficheirosBin() throws IOException {
        try (var ficheiros = Files.list(pasta)) {
            return ficheiros.filter(f -> f.getFileName().toString().endsWith(".bin"))
                    .filter(f -> Files.isRegularFile(f, LinkOption.NOFOLLOW_LINKS)).toList();
        }
    }

    private static boolean existeFicheiro(Path ficheiro) throws IOException {
        if (Files.notExists(ficheiro, LinkOption.NOFOLLOW_LINKS)) return false;
        if (!Files.isRegularFile(ficheiro, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Caminho do chunk não é um ficheiro regular");
        }
        return true;
    }

    private static byte[] descodificar(String base64) throws ProtocolException {
        try {
            return Base64.getDecoder().decode(base64);
        } catch (IllegalArgumentException e) {
            throw new ProtocolException("Base64 inválido no STORE");
        }
    }

    private static String hash(byte[] dados) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(dados));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 indisponível", e);
        }
    }

    private static void gravarAtomico(Path destino, byte[] dados) throws IOException {
        Path temporario = Files.createTempFile(destino.getParent(), ".store-", ".tmp");
        try {
            Files.write(temporario, dados, StandardOpenOption.WRITE, StandardOpenOption.SYNC);
            Files.move(temporario, destino, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            try {
                Files.deleteIfExists(temporario);
            } catch (IOException limpeza) {
                e.addSuppressed(limpeza);
            }
            throw e;
        }
    }
}

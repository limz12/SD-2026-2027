package tpf;

import java.io.IOException;
import java.net.ProtocolException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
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

    ArmazemReplica(Path pasta, long quota) throws IOException {
        this.pasta = pasta;
        this.quota = quota;
        for (Path bin : ficheirosBin()) {
            usados = Math.addExact(usados, Files.size(bin));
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

package tpf;

import java.io.IOException;
import java.net.ProtocolException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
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

/** Armazenamento opaco, acedido apenas pela fila de trabalho da replica. */
final class ArmazemReplica {
    enum Resultado { GUARDADO, EXISTENTE, QUOTA }
    record DadosChunk(String versaoChave, String salt, String nonce, byte[] dados) { }

    private static final Pattern FORMATO_ID = Pattern.compile("[0-9a-f]{64}");
    private final Path pasta;
    private final long quota;
    private MensagemWire manifesto;

    ArmazemReplica(Path pasta, long quota) throws IOException {
        this.pasta = pasta;
        this.quota = quota;
        Path ficheiro = pasta.resolve("manifesto.bin");
        if (existeFicheiro(ficheiro)) {
            try {
                manifesto = Wire.decode(Files.readString(ficheiro, StandardCharsets.UTF_8));
                if (manifesto.tipo() != MensagemWire.Tipo.MANIFESTO)
                    throw new IllegalArgumentException("Tipo de manifesto invalido");
            } catch (IllegalArgumentException e) {
                throw new IOException("Formato de manifesto.bin invalido", e);
            }
        }
    }

    // A quota e os usados contabilizam chunks; manifesto e chaves sao metadados.
    long usados() throws IOException {
        long total = 0;
        for (Path bin : ficheirosBin()) total = Math.addExact(total, Files.size(bin));
        return total;
    }

    List<String> inventario() throws IOException {
        return ficheirosBin().stream().map(Path::getFileName).map(Path::toString)
                .map(nome -> nome.substring(0, nome.length() - 4))
                .filter(id -> Files.isRegularFile(pasta.resolve(id + ".hdr"), LinkOption.NOFOLLOW_LINKS))
                .sorted().toList();
    }

    Resultado guardar(String id, String hdrB64, String binB64) throws IOException {
        validarId(id);
        Path bin = pasta.resolve(id + ".bin");
        Path hdr = pasta.resolve(id + ".hdr");
        boolean binExiste = existeFicheiro(bin);
        byte[] dados = descodificar(binB64);
        long anteriores = binExiste ? Files.size(bin) : 0;
        if (dados.length > quota - (usados() - anteriores)) return Resultado.QUOTA;
        if (!hash(dados).equals(id)) throw new ProtocolException("SHA-256 do STORE difere do chunkId");
        byte[] cabecalho = descodificar(hdrB64);
        boolean hdrExiste = existeFicheiro(hdr);
        lerCabecalho(cabecalho);
        boolean mesmosDados = binExiste && Arrays.equals(Files.readAllBytes(bin), dados);
        boolean mesmoCabecalho = hdrExiste && Arrays.equals(Files.readAllBytes(hdr), cabecalho);
        if (mesmosDados && mesmoCabecalho) return Resultado.EXISTENTE;

        // Permite repor uma copia local corrompida usando um STORE valido.
        // O .bin e publicado por ultimo; um .hdr isolado nao entra no inventario.
        if (!mesmoCabecalho) gravarAtomico(hdr, cabecalho);
        if (!mesmosDados) gravarAtomico(bin, dados);
        return Resultado.GUARDADO;
    }

    /** Devolve exatamente os bytes em disco, sem verificar hash nem apagar corrupcao. */
    DadosChunk ler(String id) throws IOException {
        validarId(id);
        Path bin = pasta.resolve(id + ".bin");
        Path hdr = pasta.resolve(id + ".hdr");
        if (!existeFicheiro(bin) || !existeFicheiro(hdr)) return null;
        String[] campos = lerCabecalho(Files.readAllBytes(hdr));
        return new DadosChunk(campos[0], campos[1], campos[2], Files.readAllBytes(bin));
    }

    boolean apagar(String id) throws IOException {
        validarId(id);
        Path bin = pasta.resolve(id + ".bin");
        Path hdr = pasta.resolve(id + ".hdr");
        boolean existeBin = existeFicheiro(bin);
        boolean existeHdr = existeFicheiro(hdr);
        if (existeBin) Files.delete(bin);
        if (existeHdr) Files.delete(hdr);
        return existeBin || existeHdr;
    }

    long versaoManifesto() {
        return manifesto == null ? 0 : Long.parseLong(manifesto.campos().get(0));
    }

    MensagemWire manifesto() { return manifesto; }

    boolean guardarManifesto(MensagemWire recebido) throws IOException {
        if (recebido.tipo() != MensagemWire.Tipo.MANIFESTO)
            throw new IllegalArgumentException("Esperava MANIFESTO");
        if (Long.parseLong(recebido.campos().get(0)) <= versaoManifesto()) return false;
        gravarAtomico(pasta.resolve("manifesto.bin"), recebido.encode().getBytes(StandardCharsets.UTF_8));
        // A memoria so muda depois da publicacao atomica em disco.
        manifesto = recebido;
        return true;
    }

    String provar(String id, long inicio, long comprimento, byte[] nonce) throws IOException {
        validarId(id);
        if (inicio < 0 || comprimento <= 0 || inicio > Long.MAX_VALUE - comprimento)
            throw new ProtocolException("Intervalo de posse invalido");
        Path bin = pasta.resolve(id + ".bin");
        if (!existeFicheiro(bin)) return null;
        MessageDigest digest = sha256();
        digest.update(nonce);
        try (FileChannel canal = FileChannel.open(bin, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
            if (canal.size() < inicio + comprimento) return null;
            canal.position(inicio);
            ByteBuffer buffer = ByteBuffer.allocate((int) Math.min(8192, comprimento));
            long restantes = comprimento;
            while (restantes > 0) {
                buffer.clear();
                buffer.limit((int) Math.min(buffer.capacity(), restantes));
                int lidos = canal.read(buffer);
                if (lidos < 0) return null;
                buffer.flip();
                digest.update(buffer);
                restantes -= lidos;
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private List<Path> ficheirosBin() throws IOException {
        try (var ficheiros = Files.list(pasta)) {
            return ficheiros.filter(f -> f.getFileName().toString().matches("[0-9a-f]{64}\\.bin"))
                    .filter(f -> Files.isRegularFile(f, LinkOption.NOFOLLOW_LINKS)).toList();
        }
    }

    private static String[] lerCabecalho(byte[] bytes) throws ProtocolException {
        String[] campos = new String(bytes, StandardCharsets.UTF_8).strip().split(";", -1);
        try {
            if (campos.length != 3 || !campos[0].equals("1")
                    || Base64.getDecoder().decode(campos[1]).length != 32
                    || Base64.getDecoder().decode(campos[2]).length != 12)
                throw new IllegalArgumentException();
        } catch (IllegalArgumentException e) {
            throw new ProtocolException("Formato do cabecalho de chunk invalido");
        }
        return campos;
    }

    private static void validarId(String id) throws ProtocolException {
        if (id == null || !FORMATO_ID.matcher(id).matches())
            throw new ProtocolException("Identificador de chunk invalido");
    }

    private static boolean existeFicheiro(Path ficheiro) throws IOException {
        if (Files.notExists(ficheiro, LinkOption.NOFOLLOW_LINKS)) return false;
        if (!Files.isRegularFile(ficheiro, LinkOption.NOFOLLOW_LINKS))
            throw new IOException("Caminho nao corresponde a um ficheiro regular");
        return true;
    }

    private static byte[] descodificar(String base64) throws ProtocolException {
        try { return Base64.getDecoder().decode(base64); }
        catch (IllegalArgumentException e) { throw new ProtocolException("Base64 invalido no STORE"); }
    }

    private static MessageDigest sha256() {
        try { return MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException("SHA-256 indisponivel", e); }
    }

    private static String hash(byte[] dados) { return HexFormat.of().formatHex(sha256().digest(dados)); }

    private static void gravarAtomico(Path destino, byte[] dados) throws IOException {
        Path temporario = Files.createTempFile(destino.getParent(), ".store-", ".tmp");
        try {
            Files.write(temporario, dados, StandardOpenOption.WRITE, StandardOpenOption.SYNC);
            Files.move(temporario, destino, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            try { Files.deleteIfExists(temporario); }
            catch (IOException limpeza) { e.addSuppressed(limpeza); }
            throw e;
        }
    }
}

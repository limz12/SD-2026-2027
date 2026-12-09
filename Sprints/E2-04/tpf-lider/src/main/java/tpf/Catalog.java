package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import tpf.EntradaCatalogo.Estado;

/** Catálogo local. As alterações só ficam visíveis depois da substituição atómica do ficheiro. */
public final class Catalog {
    private final Path ficheiro;
    private final Path ficheiroR;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();
    private int r = Wire.R;

    public Catalog(Path pastaDados) throws IOException {
        ficheiro = pastaDados.toAbsolutePath().resolve("catalogo.txt");
        ficheiroR = pastaDados.toAbsolutePath().resolve("r.txt");
        if (Files.exists(ficheiroR)) {
            try { r = Integer.parseInt(Files.readString(ficheiroR).strip()); }
            catch (NumberFormatException e) { throw new IOException("r.txt inválido", e); }
            if (r < Wire.W_MIN) throw new IOException("r.txt inferior a W_MIN");
        }
        carregar();
    }

    public synchronized EntradaCatalogo adicionar(ChunkSelado chunk) throws IOException {
        EntradaCatalogo existente = entradas.get(chunk.id());
        if (existente != null) {
            if (!existente.chunk().equals(chunk)) throw new IOException("Catálogo incompatível com o chunk " + chunk.id());
            return existente;
        }
        EntradaCatalogo entrada = new EntradaCatalogo(chunk, Set.of(), Estado.SELADO);
        guardarAlteracao(entrada);
        return entrada;
    }

    public synchronized EntradaCatalogo confirmar(String chunkId, String replica) throws IOException {
        validarReplica(replica);
        EntradaCatalogo atual = entradas.get(chunkId);
        if (atual == null) throw new IOException("Chunk desconhecido no catálogo: " + chunkId);
        if (atual.replicas().contains(replica)) return atual;

        Set<String> copias = new HashSet<>(atual.replicas());
        copias.add(replica);
        EntradaCatalogo nova = new EntradaCatalogo(atual.chunk(), copias, estadoDasCopias(copias));
        guardarAlteracao(nova);
        return nova;
    }

    public synchronized EntradaCatalogo adicionarReplica(String chunkId, String replica) throws IOException {
        return confirmar(chunkId, replica);
    }

    public synchronized EntradaCatalogo removerReplica(String chunkId, String replica) throws IOException {
        EntradaCatalogo atual = entradas.get(chunkId);
        if (atual == null) throw new IOException("Chunk desconhecido: " + chunkId);
        if (!atual.replicas().contains(replica)) return atual;
        Set<String> copias = new HashSet<>(atual.replicas());
        copias.remove(replica);
        EntradaCatalogo nova = new EntradaCatalogo(atual.chunk(), copias, estadoDasCopias(copias));
        guardarAlteracao(nova);
        return nova;
    }

    public synchronized List<EntradaCatalogo> chunksEntre(long de, long ate) {
        if (de < 1 || ate < de) throw new IllegalArgumentException("Intervalo LSN inválido");
        return snapshot().stream().filter(e -> e.chunk().lsnAte() >= de && e.chunk().lsnDe() <= ate).toList();
    }

    public synchronized Set<String> copiasNaoMortas(String id, ReplicaRegistry registry) {
        Set<String> vivas = registry.snapshot().stream()
                .filter(r -> Wire.FALHA == 4 ? r.estado() == HeartbeatMonitor.Estado.VIVA
                        : r.estado() != HeartbeatMonitor.Estado.MORTA)
                .map(ReplicaRegistry.Replica::id).collect(java.util.stream.Collectors.toSet());
        Set<String> resultado = new HashSet<>(copias(id));
        resultado.retainAll(vivas);
        return Set.copyOf(resultado);
    }

    public synchronized byte[] paraManifesto() {
        StringBuilder texto = new StringBuilder();
        for (EntradaCatalogo e : snapshot()) {
            ChunkSelado c = e.chunk();
            texto.append(c.id()).append(';').append(c.lsnDe()).append(';').append(c.lsnAte()).append(';')
                    .append(c.tamanho()).append(';').append(String.join(",", e.replicas().stream().sorted().toList()))
                    .append(';').append(e.estado()).append('\n');
        }
        return texto.toString().getBytes(StandardCharsets.UTF_8);
    }

    public synchronized void deManifesto(byte[] dados) throws IOException {
        Map<String, EntradaCatalogo> novas = new LinkedHashMap<>();
        String texto = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
                .decode(java.nio.ByteBuffer.wrap(dados)).toString();
        for (String linha : texto.split("\n")) {
            if (linha.isEmpty()) continue;
            String[] p = linha.split(";", -1);
            if (p.length != 6) throw new IOException("Manifesto com linha inválida");
            try {
                ChunkSelado chunk = new ChunkSelado(p[0], Long.parseLong(p[1]), Long.parseLong(p[2]), Long.parseLong(p[3]));
                Set<String> copias = p[4].isEmpty() ? Set.of() : Set.of(p[4].split(","));
                EntradaCatalogo entrada = new EntradaCatalogo(chunk, copias, estadoDasCopias(copias));
                if (novas.putIfAbsent(chunk.id(), entrada) != null) throw new IOException("Chunk repetido no manifesto");
            } catch (IllegalArgumentException e) { throw new IOException("Manifesto inválido", e); }
        }
        gravarAtomico(novas);
        entradas.clear(); entradas.putAll(novas);
    }

    public synchronized void configurarR(int novoR) throws IOException {
        if (novoR < Wire.W_MIN) throw new IllegalArgumentException("R inferior a W_MIN");
        Path temporario = Files.createTempFile(ficheiroR.getParent(), "r-", ".tmp");
        try {
            Files.writeString(temporario, Integer.toString(novoR), StandardCharsets.UTF_8,
                    StandardOpenOption.WRITE, StandardOpenOption.SYNC);
            Files.move(temporario, ficheiroR, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(temporario); }
        r = novoR;
        Map<String, EntradaCatalogo> atualizadas = new LinkedHashMap<>();
        for (EntradaCatalogo e : entradas.values()) atualizadas.put(e.chunk().id(),
                new EntradaCatalogo(e.chunk(), e.replicas(), estadoDasCopias(e.replicas())));
        gravarAtomico(atualizadas);
        entradas.clear(); entradas.putAll(atualizadas);
    }

    public synchronized int r() { return r; }

    public synchronized Set<String> copias(String chunkId) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        return entrada == null ? Set.of() : entrada.replicas();
    }

    public synchronized List<EntradaCatalogo> snapshot() {
        return porLsn(entradas);
    }

    public synchronized void gravarAtomico() throws IOException {
        gravarAtomico(entradas);
    }

    private void guardarAlteracao(EntradaCatalogo entrada) throws IOException {
        Map<String, EntradaCatalogo> atualizado = new LinkedHashMap<>(entradas);
        atualizado.put(entrada.chunk().id(), entrada);
        gravarAtomico(atualizado);
        entradas.put(entrada.chunk().id(), entrada);
    }

    private void gravarAtomico(Map<String, EntradaCatalogo> dados) throws IOException {
        StringBuilder texto = new StringBuilder();
        for (EntradaCatalogo entrada : porLsn(dados)) {
            ChunkSelado chunk = entrada.chunk();
            texto.append(chunk.id()).append(';').append(chunk.lsnDe()).append(';').append(chunk.lsnAte()).append(';')
                    .append(chunk.tamanho()).append(';')
                    .append(String.join(",", entrada.replicas().stream().sorted().toList())).append(';')
                    .append(entrada.estado()).append('\n');
        }
        Path temporario = Files.createTempFile(ficheiro.getParent(), "catalogo-", ".tmp");
        try {
            Files.writeString(temporario, texto, StandardCharsets.UTF_8,
                    StandardOpenOption.WRITE, StandardOpenOption.SYNC);
            Files.move(temporario, ficheiro, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            try {
                Files.deleteIfExists(temporario);
            } catch (IOException limpeza) {
                e.addSuppressed(limpeza);
            }
            throw e;
        }
    }

    private void carregar() throws IOException {
        if (Files.notExists(ficheiro)) return;
        int numero = 0;
        boolean mudouEstado = false;
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            numero++;
            try {
                String[] campos = linha.split(";", -1);
                if (campos.length != 6) throw new IllegalArgumentException("Formato da linha");
                ChunkSelado chunk = new ChunkSelado(campos[0], Long.parseLong(campos[1]), Long.parseLong(campos[2]),
                        Long.parseLong(campos[3]));
                Set<String> copias = new HashSet<>();
                if (!campos[4].isEmpty()) {
                    for (String id : campos[4].split(",", -1)) {
                        validarReplica(id);
                        if (!copias.add(id)) throw new IllegalArgumentException("Cópia repetida");
                    }
                }
                Estado estado = estadoDasCopias(copias);
                mudouEstado |= estado != Estado.valueOf(campos[5]);
                EntradaCatalogo entrada = new EntradaCatalogo(chunk, copias, estado);
                if (entradas.putIfAbsent(chunk.id(), entrada) != null) {
                    throw new IllegalArgumentException("Chunk repetido");
                }
            } catch (IllegalArgumentException e) {
                throw new IOException("Entrada inválida em catalogo.txt na linha " + numero, e);
            }
        }
        if (mudouEstado) gravarAtomico(entradas);
    }

    private Estado estadoDasCopias(Set<String> copias) {
        return copias.size() >= Math.max(Wire.W_MIN, r / 2 + 1) ? Estado.DURAVEL : Estado.SELADO;
    }

    private static void validarReplica(String id) {
        if (id == null || id.isBlank() || id.indexOf(',') >= 0 || id.indexOf(';') >= 0
                || id.codePoints().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Identificador de réplica inválido");
        }
    }

    private static List<EntradaCatalogo> porLsn(Map<String, EntradaCatalogo> dados) {
        return dados.values().stream().sorted(Comparator.comparingLong(e -> e.chunk().lsnDe())).toList();
    }
}

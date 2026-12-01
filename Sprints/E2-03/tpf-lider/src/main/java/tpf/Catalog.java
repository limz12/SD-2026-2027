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
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();

    public Catalog(Path pastaDados) throws IOException {
        ficheiro = pastaDados.toAbsolutePath().resolve("catalogo.txt");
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

    private static Estado estadoDasCopias(Set<String> copias) {
        return copias.size() >= Wire.acksParaDuravel() ? Estado.DURAVEL : Estado.SELADO;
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

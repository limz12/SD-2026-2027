package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Catálogo persistente, protegido e reescrito atomicamente. */
public final class Catalog {
    public static final class EntradaCatalogo {
        public final String id;
        public final long de, ate, tamanho;
        public final Set<String> replicas = new LinkedHashSet<>();
        public String estado = "SELADO";
        EntradaCatalogo(String id, long de, long ate, long tamanho) {
            this.id = id; this.de = de; this.ate = ate; this.tamanho = tamanho;
        }
    }
    private final Path ficheiro;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();
    public Catalog(Path ficheiro) throws IOException {
        this.ficheiro = ficheiro;
        if (Files.exists(ficheiro)) for (String linha : Files.readAllLines(ficheiro)) {
            String[] p = linha.split(";", -1);
            if (p.length != 6 || !p[0].matches("[0-9a-f]{64}")) throw new IOException("Catálogo inválido");
            try {
                EntradaCatalogo e = new EntradaCatalogo(p[0], Long.parseLong(p[1]), Long.parseLong(p[2]), Long.parseLong(p[3]));
                if (!p[4].isEmpty()) e.replicas.addAll(List.of(p[4].split(",")));
                e.estado = p[5];
                entradas.put(e.id, e);
            } catch (NumberFormatException ex) { throw new IOException("Catálogo inválido", ex); }
        }
    }
    public synchronized void adicionar(String id, long de, long ate, long tamanho) throws IOException {
        if (!entradas.containsKey(id)) {
            entradas.put(id, new EntradaCatalogo(id, de, ate, tamanho));
            try { gravarAtomico(); }
            catch (IOException e) { entradas.remove(id); throw e; }
        }
    }
    public synchronized boolean confirmar(String id, String replica) throws IOException {
        EntradaCatalogo e = entradas.get(id);
        if (e == null || !e.replicas.add(replica)) return false;
        String anterior = e.estado;
        if (e.replicas.size() >= Math.max(Wire.W_MIN, Wire.R / 2 + 1)) e.estado = "DURAVEL";
        try { gravarAtomico(); }
        catch (IOException ex) { e.replicas.remove(replica); e.estado = anterior; throw ex; }
        return true;
    }
    public synchronized Set<String> copias(String id) {
        EntradaCatalogo e = entradas.get(id);
        return e == null ? Set.of() : Set.copyOf(e.replicas);
    }
    public synchronized List<EntradaCatalogo> entradas() { return new ArrayList<>(entradas.values()); }
    public synchronized void gravarAtomico() throws IOException {
        StringBuilder b = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) b.append(e.id).append(';').append(e.de).append(';')
                .append(e.ate).append(';').append(e.tamanho).append(';')
                .append(String.join(",", e.replicas)).append(';').append(e.estado).append('\n');
        Path tmp = Files.createTempFile(ficheiro.getParent(), "catalogo-", ".tmp");
        try {
            Files.writeString(tmp, b.toString());
            Files.move(tmp, ficheiro, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(tmp); }
    }
}

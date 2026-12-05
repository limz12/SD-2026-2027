package tpf;

import java.util.Set;

public record EntradaCatalogo(ChunkSelado chunk, Set<String> replicas, Estado estado) {
    public enum Estado { SELADO, DURAVEL }

    public EntradaCatalogo {
        replicas = Set.copyOf(replicas);
    }

    public boolean subreplicado() {
        return subreplicado(Wire.R);
    }

    public boolean subreplicado(int r) {
        if (r < 1) throw new IllegalArgumentException("R deve ser positivo");
        return replicas.size() < r;
    }
}

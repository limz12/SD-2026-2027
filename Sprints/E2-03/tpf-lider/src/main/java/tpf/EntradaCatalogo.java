package tpf;

import java.util.Set;

public record EntradaCatalogo(ChunkSelado chunk, Set<String> replicas, Estado estado) {
    public enum Estado { SELADO, DURAVEL }

    public EntradaCatalogo {
        replicas = Set.copyOf(replicas);
    }

    public boolean subreplicado() {
        return replicas.size() < Wire.R;
    }
}

package tpf;

/** Metadados do par .hdr/.bin que já foi gravado em selados/. */
public record ChunkSelado(String id, long lsnDe, long lsnAte, long tamanho) {
    public ChunkSelado {
        if (id == null || !id.matches("[0-9a-f]{64}") || lsnDe < 1 || lsnAte < lsnDe || tamanho < 1) {
            throw new IllegalArgumentException("Metadados de chunk selado inválidos");
        }
    }
}

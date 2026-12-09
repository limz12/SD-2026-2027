package tpf;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

/** Rendezvous hashing ponderado pelo espaço livre efetivo. */
public final class Placement {
    public record Candidate(String id, long livre) { }
    private Placement() { }

    public static List<String> choose(String chunkId, long tamanho, int count,
            List<Candidate> candidatos, Set<String> exclude) {
        return candidatos.stream()
                .filter(c -> !exclude.contains(c.id()) && c.livre() >= tamanho + Wire.MARGEM_BYTES)
                .sorted(Comparator.<Candidate>comparingDouble(c -> score(chunkId, c)).reversed()
                        .thenComparing(Candidate::id))
                .limit(count).map(Candidate::id).toList();
    }

    private static double score(String chunkId, Candidate candidate) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest((chunkId + "|" + candidate.id()).getBytes(StandardCharsets.UTF_8));
            long bits = 0;
            for (int i = 0; i < 7; i++) bits = (bits << 8) | (digest[i] & 255L);
            double u = ((bits >>> 3) + 0.5) / 0x1.0p53;
            return Math.pow(candidate.livre(), Wire.ALFA) / -Math.log(u);
        } catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
}

package tpf;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

/** Rendezvous hashing ponderado pelo espaço livre efetivo das réplicas. */
public final class Placement {
    public record Candidato(String id, long livre) { }

    private record Pontuacao(String id, double valor) { }

    private final double alfa;
    private final long margem;

    public Placement(double alfa, long margem) {
        if (!Double.isFinite(alfa) || alfa < 0 || margem < 0) {
            throw new IllegalArgumentException("Alfa e margem devem ser valores finitos não negativos");
        }
        this.alfa = alfa;
        this.margem = margem;
    }

    public List<String> choose(String chunkId, long tamanho, int count, Collection<Candidato> candidatas,
                               Set<String> exclude) {
        if (tamanho < 0 || count < 0) {
            throw new IllegalArgumentException("O tamanho e a contagem devem ser não negativos");
        }
        if (count == 0) return List.of();

        MessageDigest sha256 = sha256();
        return candidatas.stream()
                .filter(c -> !exclude.contains(c.id()))
                // A subtração, depois da comparação, evita transbordo em tamanho + margem.
                .filter(c -> c.livre() >= tamanho && c.livre() - tamanho >= margem)
                .map(c -> new Pontuacao(c.id(), calcularPontuacao(sha256, chunkId, c)))
                .sorted(Comparator.comparingDouble(Pontuacao::valor).reversed().thenComparing(Pontuacao::id))
                .map(Pontuacao::id)
                .distinct()
                .limit(count)
                .toList();
    }

    private double calcularPontuacao(MessageDigest sha256, String chunkId, Candidato candidata) {
        byte[] hash = sha256.digest((chunkId + "|" + candidata.id()).getBytes(StandardCharsets.UTF_8));
        double u = unidade(hash);
        double sorteio = -StrictMath.log(-StrictMath.log(u));
        if (alfa == 0) return sorteio;
        double logLivre = StrictMath.log(candidata.livre());

        // A ordem do log da pontuação é a mesma da fórmula da ficha. Dividir por alfa
        // quando alfa > 1 preserva a ordem e evita transbordo para expoentes grandes.
        return alfa > 1 ? logLivre + sorteio / alfa : alfa * logLivre + sorteio;
    }

    static double unidade(byte[] hash) {
        long primeirosBits = 0;
        for (int i = 0; i < Long.BYTES; i++) {
            primeirosBits = (primeirosBits << Byte.SIZE) | Byte.toUnsignedInt(hash[i]);
        }
        long v = primeirosBits >>> (Long.SIZE - 53);
        // No maior v possível, a soma em double pode arredondar u para 1.
        return Math.min((v + 0.5) * 0x1.0p-53, Math.nextDown(1.0));
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 indisponível", e);
        }
    }
}

import java.util.List;
import java.util.Locale;
import java.util.Set;

import tpf.Placement;

/** Conta a primeira escolha para os mesmos 10 000 chunks e tres valores de alfa. */
public class PlacementAmostra {
    public static void main(String[] args) {
        long mib = 1024L * 1024;
        List<Placement.Candidato> candidatas = List.of(
                new Placement.Candidato("A", 8 * mib),
                new Placement.Candidato("B", 2 * mib),
                new Placement.Candidato("C", 4 * mib),
                new Placement.Candidato("D", 6 * mib));

        System.out.println("alfa | A (8 MiB) | B (2 MiB) | C (4 MiB) | D (6 MiB)");
        for (double alfa : new double[] { 0, 1, 2 }) {
            Placement placement = new Placement(alfa, 65_536);
            int[] contagens = new int[candidatas.size()];
            for (int i = 0; i < 10_000; i++) {
                String chunkId = String.format(Locale.ROOT, "%064x", i);
                String primeira = placement.choose(chunkId, 16_400, 1, candidatas, Set.of()).get(0);
                for (int j = 0; j < candidatas.size(); j++) {
                    if (candidatas.get(j).id().equals(primeira)) {
                        contagens[j]++;
                        break;
                    }
                }
            }
            System.out.printf(Locale.ROOT, "%4.0f | %5d %5.1f%% | %5d %5.1f%% | %5d %5.1f%% | %5d %5.1f%%%n",
                    alfa,
                    contagens[0], contagens[0] / 100.0,
                    contagens[1], contagens[1] / 100.0,
                    contagens[2], contagens[2] / 100.0,
                    contagens[3], contagens[3] / 100.0);
        }
    }
}

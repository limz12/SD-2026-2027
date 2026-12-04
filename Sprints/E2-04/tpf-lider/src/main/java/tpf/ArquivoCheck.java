package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Le o estado persistido do lider e das replicas e produz um relatorio completo. */
public final class ArquivoCheck {
    private ArquivoCheck() {}

    public static void main(String[] args) throws IOException {
        if (args.length < 2) throw new IllegalArgumentException(
                "Utilizacao: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
        String relatorio = analisar(Path.of(args[0]), argumentosParaReplicas(args), falhas(args));
        System.out.print(relatorio);
    }

    public static String analisar(Path lider, List<Path> replicas, Path falhas) throws IOException {
        StringBuilder r = new StringBuilder();
        r.append("Durabilidade\n");
        Set<String> seladosDuraveis = new HashSet<>();
        Set<String> nuncaSelados = new HashSet<>();
        analisarEventosDurabilidade(lider, seladosDuraveis, nuncaSelados);
        r.append("nunca selados: ").append(nuncaSelados).append('\n');
        r.append("selados sem DURAVEL: ").append(seladosDuraveis).append('\n');

        r.append("\nReplicacao final\n");
        Map<String, Set<String>> reais = new TreeMap<>();
        Map<String, Set<String>> catalogo = lerCatalogo(lider.resolve("catalogo.txt"));
        for (Path pasta : replicas) {
            String id = pasta.getFileName().toString();
            if (id.startsWith("dados-")) id = id.substring("dados-".length());
            if (!Files.isDirectory(pasta, LinkOption.NOFOLLOW_LINKS)) continue;
            try (var ficheiros = Files.list(pasta)) {
                for (Path bin : ficheiros.filter(p -> p.getFileName().toString().endsWith(".bin")).toList()) {
                    String nome = bin.getFileName().toString();
                    if (nome.equals("manifesto.bin")) continue;
                    reais.computeIfAbsent(nome.substring(0, nome.length() - 4), k -> new HashSet<>()).add(id);
                }
            }
        }
        int menos = 0, igual = 0, mais = 0;
        Set<String> todos = new HashSet<>();
        todos.addAll(reais.keySet()); todos.addAll(catalogo.keySet());
        for (String chunkId : todos) {
            int n = reais.getOrDefault(chunkId, Set.of()).size();
            if (n < Wire.R) menos++; else if (n == Wire.R) igual++; else mais++;
            r.append(chunkId).append(" reais=").append(reais.getOrDefault(chunkId, Set.of()))
                    .append(" catalogo=").append(catalogo.getOrDefault(chunkId, Set.of())).append('\n');
        }
        r.append("contagens menosR=").append(menos).append(" exatamenteR=").append(igual)
                .append(" maisR=").append(mais).append('\n');

        r.append("\nOcupacao\n");
        List<Double> percentagens = new ArrayList<>();
        for (Path pasta : replicas) {
            long usados = 0;
            try (var ficheiros = Files.list(pasta)) {
                for (Path f : ficheiros.filter(p -> p.getFileName().toString().endsWith(".bin")).toList())
                    if (!f.getFileName().toString().equals("manifesto.bin"))
                        usados += Files.size(f);
            }
            Path config = pasta.resolve("quota.txt");
            long quota = Files.exists(config) ? Long.parseLong(Files.readString(config).strip()) : 10_000_000;
            double pct = quota == 0 ? 0 : usados * 100.0 / quota;
            percentagens.add(pct);
            r.append(pasta.getFileName()).append(" usados=").append(usados).append(" quota=").append(quota)
                    .append(" percentagem=").append(String.format(java.util.Locale.ROOT, "%.2f", pct)).append('\n');
        }
        r.append("desvioPadrao=").append(desvioPadrao(percentagens)).append('\n');

        r.append("\nReparacoes\n");
        if (falhas != null) r.append(analisarFalhas(lider.resolve("eventos-lider.txt"), falhas));
        r.append("\nZero-knowledge\n");
        r.append(confirmarZeroKnowledge(lider.resolve("registos.log"), replicas)).append('\n');

        r.append("\nIntegridade\n");
        analisarIntegridade(lider, r);
        return r.toString();
    }

    private static List<Path> argumentosParaReplicas(String[] args) {
        List<Path> replicas = new ArrayList<>();
        int fim = args.length;
        if (args.length > 2 && args[args.length - 1].endsWith("falhas.txt")) fim--;
        for (int i = 1; i < fim; i++) replicas.add(Path.of(args[i]));
        return replicas;
    }

    private static Path falhas(String[] args) {
        return args.length > 2 && args[args.length - 1].endsWith("falhas.txt")
                ? Path.of(args[args.length - 1]) : null;
    }

    private static Map<String, Set<String>> lerCatalogo(Path ficheiro) throws IOException {
        Map<String, Set<String>> resultado = new HashMap<>();
        if (!Files.exists(ficheiro)) return resultado;
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            String[] c = linha.split(";", -1);
            if (c.length != 6) continue;
            Set<String> ids = new HashSet<>();
            if (!c[4].isEmpty()) for (String id : c[4].split(",")) ids.add(id);
            resultado.put(c[0], ids);
        }
        return resultado;
    }

    private static void analisarEventosDurabilidade(Path lider, Set<String> duraveis, Set<String> nunca) throws IOException {
        Path eventos = lider.resolve("eventos-lider.txt");
        if (!Files.exists(eventos)) return;
        for (String linha : Files.readAllLines(eventos, StandardCharsets.UTF_8)) {
            String[] c = linha.split(";", 3);
            if (c.length != 3) continue;
            if ("DURAVEL".equals(c[1])) duraveis.add(c[2]);
            if ("SELADO".equals(c[1])) duraveis.remove(c[2]);
        }
    }

    private static String analisarFalhas(Path eventos, Path falhas) throws IOException {
        StringBuilder r = new StringBuilder();
        if (!Files.exists(eventos) || !Files.exists(falhas)) return "";
        for (String linha : Files.readAllLines(falhas, StandardCharsets.UTF_8)) {
            String[] c = linha.split(";", -1);
            if (c.length != 2) continue;
            String replica = c[0];
            r.append(replica).append(" instanteFalha=").append(c[1]).append('\n');
            String primeiraReparacao = null, ultimoAck = null;
            int reparados = 0;
            for (String evento : Files.readAllLines(eventos, StandardCharsets.UTF_8)) {
                if (evento.contains(";REPARACAO;") && evento.endsWith(";" + replica)) {
                    primeiraReparacao = primeiraReparacao == null ? evento.split(";", 2)[0] : primeiraReparacao;
                    reparados++;
                }
                if (evento.contains(";ACK;") && evento.endsWith(" " + replica)) ultimoAck = evento.split(";", 2)[0];
            }
            r.append("primeiraREPARACAO=").append(primeiraReparacao).append(" ultimoACK=").append(ultimoAck)
                    .append(" chunksReparados=").append(reparados).append('\n');
        }
        return r.toString();
    }

    private static String confirmarZeroKnowledge(Path log, List<Path> replicas) throws IOException {
        if (!Files.exists(log)) return "OK: sem texto em claro";
        List<String> textos = new ArrayList<>();
        for (String linha : Files.readAllLines(log, StandardCharsets.UTF_8)) {
            String[] c = linha.split(";", -1);
            if (c.length == 5) {
                try {
                    String texto = new String(java.util.Base64.getDecoder().decode(c[4]), StandardCharsets.UTF_8);
                    if (texto.length() > 8) textos.add(texto);
                } catch (IllegalArgumentException ignored) {}
            }
        }
        int ocorrencias = 0;
        for (Path pasta : replicas) {
            try (var ficheiros = Files.walk(pasta)) {
                for (Path ficheiro : ficheiros.filter(Files::isRegularFile).toList()) {
                    if (ficheiro.getFileName().toString().equals("identidade")) continue;
                    try {
                        String conteudo = Files.readString(ficheiro, StandardCharsets.UTF_8);
                        for (String texto : textos) if (conteudo.contains(texto)) ocorrencias++;
                    } catch (IOException ignored) {}
                }
            }
        }
        return ocorrencias == 0 ? "OK: 0 textos em claro" : "FALHA: " + ocorrencias + " ocorrencias";
    }

    private static void analisarIntegridade(Path lider, StringBuilder r) throws IOException {
        Map<String, Integer> integridade = new HashMap<>(), posse = new HashMap<>();
        Path eventos = lider.resolve("eventos-lider.txt");
        if (Files.exists(eventos)) {
            for (String linha : Files.readAllLines(eventos, StandardCharsets.UTF_8)) {
                String[] c = linha.split(";", 3);
                if (c.length != 3) continue;
                String replica = c[2];
                if ("INTEGRIDADE".equals(c[1])) integridade.merge(replica, 1, Integer::sum);
                if ("POSSE_FALHOU".equals(c[1])) posse.merge(replica, 1, Integer::sum);
            }
        }
        r.append("INTEGRIDADE=").append(integridade).append(" POSSE_FALHOU=").append(posse);
    }

    private static double desvioPadrao(List<Double> valores) {
        if (valores.isEmpty()) return 0;
        double media = valores.stream().mapToDouble(Double::doubleValue).average().orElse(0);
        double soma = 0;
        for (double valor : valores) soma += (valor - media) * (valor - media);
        return Math.sqrt(soma / valores.size());
    }
}

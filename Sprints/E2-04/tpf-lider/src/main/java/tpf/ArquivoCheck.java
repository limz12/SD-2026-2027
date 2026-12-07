package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Relatório offline dos ficheiros produzidos nos ensaios E2-04. */
public final class ArquivoCheck {
    private ArquivoCheck() { }
    public static void main(String[] args) throws Exception {
        if (args.length < 2) throw new IllegalArgumentException(
                "ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
        Path lider = Path.of(args[0]);
        List<Path> replicas = new ArrayList<>();
        Path falhas = null;
        for (int i = 1; i < args.length; i++) {
            Path p = Path.of(args[i]);
            if (p.getFileName().toString().equals("falhas.txt")) falhas = p;
            else replicas.add(p);
        }
        System.out.print(analisar(lider, replicas, falhas));
    }
    public static String analisar(Path lider, List<Path> replicas, Path falhas) throws IOException {
        Catalog catalogo = new Catalog(lider);
        List<Registo> finalLog = lerLog(lider.resolve("registos.log"));
        Path referencia = lider.resolve("referencia.log");
        List<Registo> original = Files.exists(referencia) ? lerLog(referencia) : List.of();
        Map<String, Path> pastas = new HashMap<>();
        Map<String, Set<String>> reais = new HashMap<>();
        for (Path pasta : replicas) {
            String id = pasta.getFileName().toString().replaceFirst("^dados-", "");
            pastas.put(id, pasta);
            try (var files = Files.list(pasta)) {
                files.filter(p -> p.getFileName().toString().matches("[0-9a-f]{64}\\.bin"))
                        .forEach(p -> reais.computeIfAbsent(p.getFileName().toString().substring(0, 64),
                                k -> new HashSet<>()).add(id));
            }
        }
        StringBuilder out = new StringBuilder();
        out.append("1. Durabilidade\n");
        if (!Files.exists(referencia)) out.append("referencia.log ausente; comparação de perdas indisponível\n");
        else {
            Set<Long> presentes = new HashSet<>(); finalLog.forEach(r -> presentes.add(r.getLsn()));
            List<Long> naoSelados = new ArrayList<>(), semDurabilidade = new ArrayList<>();
            for (Registo r : original) if (!presentes.contains(r.getLsn())) {
                boolean seladoDuravel = catalogo.snapshot().stream().anyMatch(e -> e.estado() == EntradaCatalogo.Estado.DURAVEL
                        && e.chunk().lsnDe() <= r.getLsn() && e.chunk().lsnAte() >= r.getLsn());
                if (seladoDuravel) out.append("ALERTA LSN durável perdido ").append(r.getLsn()).append('\n');
                else {
                    boolean selado = catalogo.snapshot().stream().anyMatch(e -> e.chunk().lsnDe() <= r.getLsn()
                            && e.chunk().lsnAte() >= r.getLsn());
                    (selado ? semDurabilidade : naoSelados).add(r.getLsn());
                }
            }
            out.append("nunca selados ").append(naoSelados).append("; selados sem DURAVEL ")
                    .append(semDurabilidade).append('\n');
        }
        out.append("2. Replicação final\n");
        int menos = 0, igual = 0, mais = 0;
        for (EntradaCatalogo e : catalogo.snapshot()) {
            Set<String> presentes = reais.getOrDefault(e.chunk().id(), Set.of());
            out.append(e.chunk().id()).append(" catálogo=").append(e.replicas())
                    .append(" disco=").append(presentes).append('\n');
            if (presentes.size() < catalogo.r()) menos++;
            else if (presentes.size() == catalogo.r()) igual++;
            else mais++;
        }
        out.append("menos=").append(menos).append(" exatamente=").append(igual).append(" mais=").append(mais).append('\n');
        out.append("3. Ocupação\n");
        List<Double> percentagens = new ArrayList<>();
        for (var entry : pastas.entrySet()) {
            long usados = 0;
            try (var files = Files.list(entry.getValue())) {
                for (Path p : files.filter(f -> f.getFileName().toString().matches("[0-9a-f]{64}\\.bin")).toList())
                    usados += Files.size(p);
            }
            Path quotaFile = entry.getValue().resolve("quota.txt");
            long quota = Files.exists(quotaFile) ? Long.parseLong(Files.readString(quotaFile).strip()) : 0;
            double percentagem = quota == 0 ? 0 : usados * 100.0 / quota;
            if (quota > 0) percentagens.add(percentagem);
            out.append(entry.getKey()).append(" ").append(usados).append('/').append(quota)
                    .append(" bytes ").append(String.format(java.util.Locale.ROOT, "%.2f%%", percentagem)).append('\n');
        }
        double media = percentagens.stream().mapToDouble(Double::doubleValue).average().orElse(0);
        double variancia = percentagens.stream().mapToDouble(p -> Math.pow(p - media, 2)).average().orElse(0);
        out.append("desvio-padrão=").append(String.format(java.util.Locale.ROOT, "%.2f", Math.sqrt(variancia))).append(" pp\n");
        List<String> eventos = Files.exists(lider.resolve("eventos-lider.txt"))
                ? Files.readAllLines(lider.resolve("eventos-lider.txt")) : List.of();
        out.append("4. Reparações\n");
        if (falhas != null && Files.exists(falhas)) out.append("falhas injetadas ").append(Files.readAllLines(falhas)).append('\n');
        long reparacoes = eventos.stream().filter(e -> e.contains(";REPARACAO;")).count();
        out.append("eventos REPARACAO=").append(reparacoes).append('\n');
        if (falhas != null && Files.exists(falhas)) for (String linha : Files.readAllLines(falhas)) {
            String[] p = linha.split(";", -1);
            if (p.length != 2) throw new IOException("falhas.txt inválido");
            long inicio = Long.parseLong(p[1]);
            long morta = Long.MAX_VALUE, primeira = Long.MAX_VALUE, ultimoAck = 0;
            Set<String> chunksReparados = new HashSet<>();
            for (String evento : eventos) {
                String[] partes = evento.split(";", 4);
                if (partes.length < 3) continue;
                long instante;
                try { instante = Long.parseLong(partes[0]); }
                catch (NumberFormatException e) { continue; }
                if (instante < inicio) continue;
                if (partes[1].equals("ESTADO") && partes[2].startsWith(p[0] + " ")
                        && partes[2].endsWith("MORTA")) morta = Math.min(morta, instante);
                if (partes[1].equals("REPARACAO") && morta != Long.MAX_VALUE) {
                    primeira = Math.min(primeira, instante);
                    String[] detalhe = partes[2].split(";");
                    if (detalhe.length > 0) chunksReparados.add(detalhe[0]);
                }
                if (partes[1].equals("ACK") && primeira != Long.MAX_VALUE) ultimoAck = Math.max(ultimoAck, instante);
            }
            out.append(p[0]).append(" MORTA=").append(morta == Long.MAX_VALUE ? "n/d" : morta)
                    .append(" primeira REPARACAO=").append(primeira == Long.MAX_VALUE ? "n/d" : primeira)
                    .append(" último ACK=").append(ultimoAck == 0 ? "n/d" : ultimoAck)
                    .append(" chunks=").append(chunksReparados.size()).append('\n');
        }
        out.append("5. Zero-knowledge\n");
        Set<String> trechos = new HashSet<>();
        for (Registo r : original.isEmpty() ? finalLog : original) {
            String texto = r.getTexto();
            for (int i = 0; i + 9 <= texto.length(); i++) trechos.add(texto.substring(i, i + 9));
        }
        long ocorrencias = 0;
        for (Path pasta : replicas) try (var files = Files.list(pasta)) {
            for (Path p : files.filter(Files::isRegularFile).toList()) {
                String conteudo = new String(Files.readAllBytes(p), StandardCharsets.UTF_8);
                for (int i = 0; i + 9 <= conteudo.length(); i++)
                    if (trechos.contains(conteudo.substring(i, i + 9))) ocorrencias++;
            }
        }
        out.append("ocorrências de texto em claro=").append(ocorrencias).append('\n');
        out.append("6. Integridade\n");
        Map<String, Integer> integridade = new HashMap<>();
        for (String e : eventos) if (e.contains(";INTEGRIDADE;") || e.contains(";POSSE_FALHOU;")) {
            String[] p = e.split(";", -1);
            if (p.length >= 4) integridade.merge(p[3], 1, Integer::sum);
        }
        out.append(integridade).append('\n');
        return out.toString();
    }
    private static List<Registo> lerLog(Path ficheiro) throws IOException {
        if (!Files.exists(ficheiro)) return List.of();
        List<Registo> resultado = new ArrayList<>();
        for (String linha : Files.readAllLines(ficheiro)) if (!linha.isEmpty()) resultado.add(Registo.fromLine(linha));
        return resultado;
    }
}

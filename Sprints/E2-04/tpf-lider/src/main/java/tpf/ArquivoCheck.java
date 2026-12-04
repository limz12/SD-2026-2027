package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Ferramenta de análise do estado final do líder e das réplicas.
 *
 * Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]
 *
 * Produz um relatório com 6 secções:
 * 1. Durabilidade
 * 2. Replicação final
 * 3. Ocupação
 * 4. Reparações
 * 5. Zero-knowledge
 * 6. Integridade
 */
public final class ArquivoCheck {

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.err.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
            System.exit(1);
        }

        Path pastaLider = Path.of(args[0]);
        List<Path> pastasReplica = new ArrayList<>();
        Path ficheiroFalhas = null;

        for (int i = 1; i < args.length; i++) {
            Path p = Path.of(args[i]);
            String nome = p.getFileName().toString();
            if (ficheiroFalhas == null && nome.equals("falhas.txt") && Files.isRegularFile(p)) {
                ficheiroFalhas = p;
            } else {
                pastasReplica.add(p);
            }
        }

        StringBuilder relatorio = new StringBuilder();

        relatorio.append("============================================================\n");
        relatorio.append("ARQUIVOCHECK - RELATORIO DE ANALISE\n");
        relatorio.append("============================================================\n\n");

        analisarDurabilidade(pastaLider, relatorio);
        relatorio.append("\n");

        analisarReplicacaoFinal(pastaLider, pastasReplica, relatorio);
        relatorio.append("\n");

        analisarOcupacao(pastasReplica, relatorio);
        relatorio.append("\n");

        analisarReparacoes(pastaLider, pastasReplica, ficheiroFalhas, relatorio);
        relatorio.append("\n");

        analisarZeroKnowledge(pastaLider, pastasReplica, relatorio);
        relatorio.append("\n");

        analisarIntegridade(pastaLider, pastasReplica, relatorio);
        relatorio.append("\n");

        relatorio.append("============================================================\n");
        relatorio.append("FIM DO RELATORIO\n");
        relatorio.append("============================================================\n");

        System.out.print(relatorio);
    }

    /* ======================================================== */
    /* Secção 1: Durabilidade                                   */
    /* ======================================================== */

    private static void analisarDurabilidade(Path pastaLider, StringBuilder relatorio) throws IOException {
        Path registosLog = pastaLider.resolve("registos.log");
        Path eventosLider = pastaLider.resolve("eventos-lider.txt");

        // LSNs que deveriam estar no registos.log (a partir dos eventos REGISTO)
        Set<Long> lsnsEsperados = new TreeSet<>();
        // LSNs selados (evento SELADO)
        Set<Long> lsnsSelados = new TreeSet<>();
        // LSNs marcados DURAVEL
        Set<Long> lsnsDuraveis = new TreeSet<>();

        if (Files.isRegularFile(eventosLider)) {
            for (String linha : Files.readAllLines(eventosLider)) {
                String[] campos = linha.split(";", 3);
                if (campos.length < 2) continue;
                String evento = campos[1];
                String detalhe = campos.length > 2 ? campos[2] : "";

                if ("REGISTO".equals(evento)) {
                    Matcher m = Pattern.compile("lsn=(\\d+)").matcher(detalhe);
                    if (m.find()) {
                        lsnsEsperados.add(Long.parseLong(m.group(1)));
                    }
                } else if ("SELADO".equals(evento)) {
                    Matcher m = Pattern.compile("lsn=(\\d+)\\.\\.(\\d+)").matcher(detalhe);
                    if (m.find()) {
                        long de = Long.parseLong(m.group(1));
                        long ate = Long.parseLong(m.group(2));
                        for (long lsn = de; lsn <= ate; lsn++) {
                            lsnsSelados.add(lsn);
                        }
                    }
                } else if ("DURAVEL".equals(evento)) {
                    Matcher m = Pattern.compile("chunkId=([0-9a-f]+)").matcher(detalhe);
                    if (m.find()) {
                        // DURAVEL refere-se a um chunk; os LSNs desse chunk sao considerados duraveis
                        String chunkId = m.group(1);
                        // Na pratica precisaríamos do catalogo para saber os LSNs do chunk.
                        // Aqui registamos apenas que o chunk eh duravel.
                    }
                }
            }
        }

        // LSNs que estao no registos.log final
        Set<Long> lsnsPresentes = new TreeSet<>();
        if (Files.isRegularFile(registosLog)) {
            for (String linha : Files.readAllLines(registosLog)) {
                if (linha.isBlank()) continue;
                String[] campos = linha.split(";", -1);
                if (campos.length >= 1) {
                    try {
                        lsnsPresentes.add(Long.parseLong(campos[0]));
                    } catch (NumberFormatException ignored) {
                    }
                }
            }
        }

        // LSNs em falta (durabilidade comprometida)
        List<Long> lsnsFalta = new ArrayList<>();
        for (long lsn : lsnsEsperados) {
            if (!lsnsPresentes.contains(lsn)) {
                lsnsFalta.add(lsn);
            }
        }

        // Separar em nunca selados e selados sem DURAVEL
        List<Long> nuncaSelados = new ArrayList<>();
        List<Long> seladosSemDuravel = new ArrayList<>();
        for (long lsn : lsnsFalta) {
            if (lsnsSelados.contains(lsn)) {
                seladosSemDuravel.add(lsn);
            } else {
                nuncaSelados.add(lsn);
            }
        }

        relatorio.append("LSNs esperados (eventos REGISTO): ").append(lsnsEsperados.size()).append("\n");
        relatorio.append("LSNs presentes no registos.log: ").append(lsnsPresentes.size()).append("\n");
        relatorio.append("LSNs em falta (durabilidade comprometida): ").append(lsnsFalta.size()).append("\n");
        relatorio.append("  - Nunca selados: ").append(nuncaSelados.size()).append("\n");
        if (!nuncaSelados.isEmpty()) {
            relatorio.append("    ").append(nuncaSelados.stream().map(String::valueOf).collect(Collectors.joining(","))).append("\n");
        }
        relatorio.append("  - Selados sem DURAVEL: ").append(seladosSemDuravel.size()).append("\n");
        if (!seladosSemDuravel.isEmpty()) {
            relatorio.append("    ").append(seladosSemDuravel.stream().map(String::valueOf).collect(Collectors.joining(","))).append("\n");
        }
    }

    /* ======================================================== */
    /* Secção 2: Replicação final                               */
    /* ======================================================== */

    private static void analisarReplicacaoFinal(Path pastaLider, List<Path> pastasReplica,
                                                StringBuilder relatorio) throws IOException {
        Path catalogo = pastaLider.resolve("catalogo.txt");
        if (!Files.isRegularFile(catalogo)) {
            relatorio.append("Catalogo nao encontrado.\n");
            return;
        }

        // Inventario de cada réplica (quais chunks tem de facto)
        Map<String, Set<String>> chunksPorReplica = new TreeMap<>();
        for (Path pastaReplica : pastasReplica) {
            String idReplica = extrairIdReplica(pastaReplica);
            Set<String> chunks = new HashSet<>();
            try (Stream<Path> ficheiros = Files.list(pastaReplica)) {
                ficheiros.filter(f -> f.getFileName().toString().endsWith(".bin"))
                        .forEach(f -> {
                            String nome = f.getFileName().toString();
                            chunks.add(nome.substring(0, nome.length() - 4));
                        });
            }
            chunksPorReplica.put(idReplica, chunks);
        }

        // Ler catalogo
        int menosR = 0;
        int exatamenteR = 0;
        int maisR = 0;

        relatorio.append("Chunk (inicio) | Replicas no catalogo | Replicas de facto | Estado\n");
        for (String linha : Files.readAllLines(catalogo)) {
            if (linha.isBlank()) continue;
            String[] campos = linha.split(";", -1);
            if (campos.length < 5) continue;
            String chunkId = campos[0];
            String replicasCatStr = campos[4];
            Set<String> replicasCat = new HashSet<>();
            if (!replicasCatStr.isBlank()) {
                for (String r : replicasCatStr.split(",", -1)) {
                    replicasCat.add(r);
                }
            }

            // Quais replicas de facto tem o chunk
            Set<String> replicasDeFacto = new TreeSet<>();
            for (Map.Entry<String, Set<String>> entry : chunksPorReplica.entrySet()) {
                if (entry.getValue().contains(chunkId)) {
                    replicasDeFacto.add(entry.getKey());
                }
            }

            int n = replicasDeFacto.size();
            if (n < Wire.R) menosR++;
            else if (n == Wire.R) exatamenteR++;
            else maisR++;

            String estado = n < Wire.R ? "SUBREPLICADO" : (n == Wire.R ? "OK" : "EXCESSO");
            relatorio.append(chunkId.substring(0, Math.min(12, chunkId.length()))).append("... | ")
                    .append(replicasCat).append(" | ")
                    .append(replicasDeFacto).append(" | ")
                    .append(estado).append("\n");
        }

        relatorio.append("\nResumo:\n");
        relatorio.append("  Chunks com menos de R copias: ").append(menosR).append("\n");
        relatorio.append("  Chunks com exatamente R copias: ").append(exatamenteR).append("\n");
        relatorio.append("  Chunks com mais de R copias: ").append(maisR).append("\n");
    }

    /* ======================================================== */
    /* Secção 3: Ocupação                                       */
    /* ======================================================== */

    private static void analisarOcupacao(List<Path> pastasReplica, StringBuilder relatorio) throws IOException {
        relatorio.append("Replica | Usados (bytes) | Quota (bytes) | Percentagem\n");

        List<Double> percentagens = new ArrayList<>();
        for (Path pastaReplica : pastasReplica) {
            String idReplica = extrairIdReplica(pastaReplica);

            long usados = 0;
            try (Stream<Path> ficheiros = Files.list(pastaReplica)) {
                usados = ficheiros.filter(f -> f.getFileName().toString().endsWith(".bin"))
                        .mapToLong(f -> {
                            try {
                                return Files.size(f);
                            } catch (IOException e) {
                                return 0L;
                            }
                        })
                        .sum();
            }

            // A quota nao esta num ficheiro separado; tentamos ler do ficheiro de eventos da replica
            // ou assumimos 0 se nao encontrarmos.
            long quota = 0;
            Path eventosReplica = pastaReplica.getParent().resolve("eventos-" + idReplica + ".txt");
            if (Files.isRegularFile(eventosReplica)) {
                for (String linha : Files.readAllLines(eventosReplica)) {
                    String[] campos = linha.split(";", 3);
                    if (campos.length == 3 && "HB".equals(campos[1])) {
                        // HB:<id>;<usados>;<quota>[,<versaoManifesto>]
                        String[] hbCampos = campos[2].split(" ", -1);
                        if (hbCampos.length >= 2) {
                            try {
                                quota = Long.parseLong(hbCampos[1]);
                            } catch (NumberFormatException ignored) {
                            }
                        }
                    }
                }
            }

            double pct = quota > 0 ? (double) usados * 100.0 / quota : 0.0;
            percentagens.add(pct);

            relatorio.append(idReplica).append(" | ")
                    .append(usados).append(" | ")
                    .append(quota).append(" | ")
                    .append(String.format("%.2f%%", pct)).append("\n");
        }

        if (!percentagens.isEmpty()) {
            double media = percentagens.stream().mapToDouble(d -> d).average().orElse(0.0);
            double variancia = percentagens.stream().mapToDouble(d -> Math.pow(d - media, 2)).average().orElse(0.0);
            double desvio = Math.sqrt(variancia);
            relatorio.append("\nDesvio-padrao das percentagens: ").append(String.format("%.2f%%", desvio)).append("\n");
        }
    }

    /* ======================================================== */
    /* Secção 4: Reparações                                     */
    /* ======================================================== */

    private static void analisarReparacoes(Path pastaLider, List<Path> pastasReplica,
                                           Path ficheiroFalhas, StringBuilder relatorio) throws IOException {
        Path eventosLider = pastaLider.resolve("eventos-lider.txt");

        // Instantes de MORTA por replica
        Map<String, Long> instantesMorta = new TreeMap<>();
        if (Files.isRegularFile(eventosLider)) {
            for (String linha : Files.readAllLines(eventosLider)) {
                String[] campos = linha.split(";", 3);
                if (campos.length < 2) continue;
                String evento = campos[1];
                String detalhe = campos.length > 2 ? campos[2] : "";

                if ("ESTADO".equals(evento)) {
                    Matcher m = Pattern.compile("(\\S+) \\S+ -> MORTA").matcher(detalhe);
                    if (m.find()) {
                        instantesMorta.put(m.group(1), Long.parseLong(campos[0]));
                    }
                }
            }
        }

        // Primeiro REPARACAO por replica de destino
        Map<String, Long> primeirosReparacao = new TreeMap<>();
        // Ultimo ACK por replica
        Map<String, Long> ultimosAck = new TreeMap<>();
        // Numero de chunks reparados por replica de destino
        Map<String, Integer> chunksReparados = new TreeMap<>();

        if (Files.isRegularFile(eventosLider)) {
            for (String linha : Files.readAllLines(eventosLider)) {
                String[] campos = linha.split(";", 3);
                if (campos.length < 2) continue;
                String instante = campos[0];
                String evento = campos[1];
                String detalhe = campos.length > 2 ? campos[2] : "";

                if ("REPARACAO".equals(evento)) {
                    // formato: "chunkId origem destino"
                    String[] partes = detalhe.split(" ", 3);
                    if (partes.length >= 3) {
                        String destino = partes[2];
                        chunksReparados.merge(destino, 1, Integer::sum);
                        if (!primeirosReparacao.containsKey(destino)) {
                            primeirosReparacao.put(destino, Long.parseLong(instante));
                        }
                    }
                } else if ("ACK".equals(evento)) {
                    // formato: "chunkId replica"
                    String[] partes = detalhe.split(" ", 2);
                    if (partes.length == 2) {
                        String replica = partes[1];
                        ultimosAck.put(replica, Long.parseLong(instante));
                    }
                }
            }
        }

        relatorio.append("Replica | Instante MORTA | Primeiro REPARACAO | Ultimo ACK | Chunks reparados\n");
        Set<String> todasReplicas = new TreeSet<>();
        todasReplicas.addAll(instantesMorta.keySet());
        todasReplicas.addAll(primeirosReparacao.keySet());
        todasReplicas.addAll(ultimosAck.keySet());
        todasReplicas.addAll(chunksReparados.keySet());

        for (String replica : todasReplicas) {
            Long morta = instantesMorta.get(replica);
            Long reparacao = primeirosReparacao.get(replica);
            Long ack = ultimosAck.get(replica);
            Integer reparados = chunksReparados.getOrDefault(replica, 0);

            relatorio.append(replica).append(" | ")
                    .append(morta != null ? morta : "-").append(" | ")
                    .append(reparacao != null ? reparacao : "-").append(" | ")
                    .append(ack != null ? ack : "-").append(" | ")
                    .append(reparados).append("\n");
        }
    }

    /* ======================================================== */
    /* Secção 5: Zero-knowledge                                 */
    /* ======================================================== */

    private static void analisarZeroKnowledge(Path pastaLider, List<Path> pastasReplica,
                                              StringBuilder relatorio) throws IOException {
        // Extrair textos do registos.log com mais de 8 caracteres
        Set<String> textosReferencia = new HashSet<>();
        Path registosLog = pastaLider.resolve("registos.log");
        if (Files.isRegularFile(registosLog)) {
            for (String linha : Files.readAllLines(registosLog)) {
                if (linha.isBlank()) continue;
                String[] campos = linha.split(";", -1);
                if (campos.length >= 5) {
                    String texto = campos[4];
                    // Decodificar Base64
                    try {
                        byte[] bytes = Base64.getDecoder().decode(texto);
                        String textoClaro = new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
                        if (textoClaro.length() > 8) {
                            textosReferencia.add(textoClaro);
                        }
                    } catch (IllegalArgumentException ignored) {
                    }
                }
            }
        }

        boolean violaZeroKnowledge = false;
        for (Path pastaReplica : pastasReplica) {
            String idReplica = extrairIdReplica(pastaReplica);
            try (Stream<Path> ficheiros = Files.list(pastaReplica)) {
                List<Path> todosFicheiros = ficheiros.filter(Files::isRegularFile).toList();
                for (Path ficheiro : todosFicheiros) {
                    String nome = ficheiro.getFileName().toString();
                    if (nome.equals(".replica.lock")) continue;
                    String conteudo;
                    try {
                        conteudo = Files.readString(ficheiro);
                    } catch (IOException e) {
                        continue;
                    }
                    for (String texto : textosReferencia) {
                        if (conteudo.contains(texto)) {
                            violaZeroKnowledge = true;
                            relatorio.append("VIOLACAO: ").append(idReplica)
                                    .append(" / ").append(nome)
                                    .append(" contem texto do registos.log: \"")
                                    .append(texto.substring(0, Math.min(20, texto.length())))
                                    .append("...\"\n");
                        }
                    }
                }
            }
        }

        if (!violaZeroKnowledge) {
            relatorio.append("Zero-knowledge respeitado: nenhum ficheiro de replica contem texto claro do registos.log.\n");
        }
    }

    /* ======================================================== */
    /* Secção 6: Integridade                                    */
    /* ======================================================== */

    private static void analisarIntegridade(Path pastaLider, List<Path> pastasReplica,
                                            StringBuilder relatorio) throws IOException {
        Path eventosLider = pastaLider.resolve("eventos-lider.txt");

        Map<String, List<String>> integridadePorReplica = new TreeMap<>();
        Map<String, List<String>> posseFalhouPorReplica = new TreeMap<>();

        if (Files.isRegularFile(eventosLider)) {
            for (String linha : Files.readAllLines(eventosLider)) {
                String[] campos = linha.split(";", 3);
                if (campos.length < 2) continue;
                String evento = campos[1];
                String detalhe = campos.length > 2 ? campos[2] : "";

                if ("INTEGRIDADE".equals(evento)) {
                    // formato: "chunkId replica"
                    String[] partes = detalhe.split(" ", 2);
                    if (partes.length == 2) {
                        integridadePorReplica.computeIfAbsent(partes[1], k -> new ArrayList<>())
                                .add(partes[0]);
                    }
                } else if ("POSSE_FALHOU".equals(evento)) {
                    // formato: "chunkId replica" ou "chunkId replica timeout"
                    String[] partes = detalhe.split(" ", 2);
                    if (partes.length >= 2) {
                        posseFalhouPorReplica.computeIfAbsent(partes[1], k -> new ArrayList<>())
                                .add(partes[0]);
                    }
                }
            }
        }

        relatorio.append("Replica | INTEGRIDADE (chunks) | POSSE_FALHOU (chunks)\n");
        Set<String> todasReplicas = new TreeSet<>();
        todasReplicas.addAll(integridadePorReplica.keySet());
        todasReplicas.addAll(posseFalhouPorReplica.keySet());

        for (String replica : todasReplicas) {
            List<String> integ = integridadePorReplica.getOrDefault(replica, List.of());
            List<String> posse = posseFalhouPorReplica.getOrDefault(replica, List.of());
            relatorio.append(replica).append(" | ")
                    .append(integ.size()).append(" (").append(String.join(",", integ)).append(") | ")
                    .append(posse.size()).append(" (").append(String.join(",", posse)).append(")\n");
        }

        if (todasReplicas.isEmpty()) {
            relatorio.append("Sem eventos de integridade registados.\n");
        }
    }

    /* ======================================================== */
    /* Helpers                                                  */
    /* ======================================================== */

    private static String extrairIdReplica(Path pastaReplica) {
        String nome = pastaReplica.getFileName().toString();
        if (nome.startsWith("dados-")) {
            return nome.substring(6);
        }
        return nome;
    }
}

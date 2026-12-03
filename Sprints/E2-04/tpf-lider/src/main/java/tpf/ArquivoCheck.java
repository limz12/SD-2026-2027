package tpf;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Análise offline: não abre serviços, não cria chaves e nunca altera as pastas analisadas. */
public final class ArquivoCheck {
    private static final Pattern BIN = Pattern.compile("([0-9a-f]{64})\\.bin");
    private static final Pattern SELAGEM = Pattern.compile("chunkId=([0-9a-f]{64});lsn=(\\d+)\\.\\.(\\d+);tamanho=(\\d+)");
    private ArquivoCheck() { }

    private record Evento(long instante, String tipo, String detalhe) { }
    private record Entrada(ChunkSelado chunk, Set<String> replicas) { }
    private record Replica(String id, Path pasta, Long quota, Map<String, Boolean> chunks, long usados) { }
    private record Selagem(String id, long de, long ate) { }

    public static void main(String[] args) throws IOException {
        if (args.length < 2) throw new IllegalArgumentException(
            "Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
        int fim = args.length;
        Path ultimo = Path.of(args[fim - 1]);
        Path falhas = Files.isRegularFile(ultimo, LinkOption.NOFOLLOW_LINKS) ? ultimo : null;
        if (falhas != null) fim--;
        if (fim < 2) throw new IllegalArgumentException("Indique pelo menos uma pasta de réplica");
        List<Path> replicas = new ArrayList<>();
        for (int i = 1; i < fim; i++) replicas.add(Path.of(args[i]));
        System.out.print(analisar(Path.of(args[0]), replicas, falhas));
    }

    public static String analisar(Path lider, List<Path> pastas, Path falhas) throws IOException {
        pastaObrigatoria(lider);
        if (pastas.isEmpty()) throw new IllegalArgumentException("Faltam pastas de réplicas");
        Map<Long, Registo> finais = log(lider.resolve("registos.log"));
        Path referencia = lider.resolve("registos-referencia.log");
        Map<Long, Registo> originais = Files.exists(referencia) ? log(referencia) : null;
        List<Evento> eventos = eventos(lider.resolve("eventos-lider.txt"));
        List<Evento> historico = juntarEventos(eventos(lider.resolve("eventos-referencia.txt")), eventos);
        Map<String, Entrada> catalogo = catalogo(lider.resolve("catalogo.txt"));
        List<Replica> replicas = new ArrayList<>();
        Set<String> ids = new HashSet<>();
        Set<Path> caminhos = new HashSet<>();
        for (Path pasta : pastas) {
            pastaObrigatoria(pasta);
            if (!caminhos.add(pasta.toRealPath())) throw new IOException("Pasta de réplica repetida");
            Replica replica = replica(pasta);
            if (!ids.add(replica.id())) throw new IOException("ID de réplica repetido: " + replica.id());
            replicas.add(replica);
        }
        replicas.sort(Comparator.comparing(Replica::id));
        int r = Wire.R;
        for (Evento evento : eventos) if (evento.tipo().equals("CONFIG_R") || evento.tipo().equals("CONFIG_INICIAL")) {
            String[] c = evento.detalhe().split(";", -1);
            try {
                if (evento.tipo().equals("CONFIG_R")) {
                    if (c.length != 2 || Integer.parseInt(c[0]) < 1 || (r = Integer.parseInt(c[1])) < 1)
                        throw new IllegalArgumentException();
                } else if (c.length != 1 || (r = Integer.parseInt(c[0])) < 1) throw new IllegalArgumentException();
            } catch (IllegalArgumentException e) { throw new IOException("Evento de configuração inválido", e); }
        }
        StringBuilder out = new StringBuilder("ArquivoCheck — análise offline\n");
        out.append("R final=").append(r).append(" (CONFIG_INICIAL/CONFIG_R; na ausência, -Dtpf.r/default).\n");
        out.append("Comparação limitada às pastas fornecidas; usar snapshots de processos parados.\n");
        durabilidade(out, finais, originais, historico,
            Files.exists(lider.resolve("eventos-lider.txt")) || Files.exists(lider.resolve("eventos-referencia.txt")));
        replicacao(out, catalogo, replicas, r);
        ocupacao(out, replicas);
        reparacoes(out, falhas, historico);
        List<Registo> textos = new ArrayList<>(finais.values());
        if (originais != null) textos.addAll(originais.values());
        zeroKnowledge(out, replicas, textos);
        integridade(out, historico);
        return out.toString();
    }

    private static void durabilidade(StringBuilder out, Map<Long, Registo> finais,
            Map<Long, Registo> referencia, List<Evento> eventos, boolean historicoPresente) throws IOException {
        out.append("\n1. Durabilidade\n");
        if (referencia == null) {
            out.append("INDETERMINADA: falta registos-referencia.log; não é possível contar perdas.\n");
            return;
        }
        List<Selagem> selagens = new ArrayList<>();
        Set<String> duraveis = new HashSet<>();
        for (Evento e : eventos) {
            if (e.tipo().equals("SELADO")) {
                Matcher m = SELAGEM.matcher(e.detalhe());
                if (!m.matches()) throw new IOException("Evento SELADO inválido");
                try {
                    ChunkSelado c = new ChunkSelado(m.group(1), Long.parseLong(m.group(2)),
                        Long.parseLong(m.group(3)), Long.parseLong(m.group(4)));
                    selagens.add(new Selagem(c.id(), c.lsnDe(), c.lsnAte()));
                } catch (IllegalArgumentException ex) { throw new IOException("Intervalo SELADO inválido", ex); }
            }
            if (e.tipo().equals("DURAVEL")) duraveis.add(e.detalhe());
        }
        List<Long> abertos = new ArrayList<>(), selados = new ArrayList<>(), perdidosDuraveis = new ArrayList<>();
        List<Long> diferentes = new ArrayList<>();
        for (Registo registo : referencia.values()) {
            Registo finalRegisto = finais.get(registo.getLsn());
            if (finalRegisto != null) {
                if (!finalRegisto.toLine().equals(registo.toLine())) diferentes.add(registo.getLsn());
                continue;
            }
            List<Selagem> correspondentes = selagens.stream()
                .filter(s -> s.de() <= registo.getLsn() && s.ate() >= registo.getLsn()).toList();
            if (correspondentes.stream().anyMatch(s -> duraveis.contains(s.id()))) perdidosDuraveis.add(registo.getLsn());
            else if (!correspondentes.isEmpty()) selados.add(registo.getLsn());
            else abertos.add(registo.getLsn());
        }
        out.append("Referência=").append(referencia.size()).append("; final=").append(finais.size()).append('\n');
        if (historicoPresente) {
            out.append("Nunca selados segundo os eventos disponíveis: ").append(intervalos(abertos)).append('\n');
            out.append("Selados sem DURAVEL: ").append(intervalos(selados)).append('\n');
            out.append("DURAVEIS PERDIDOS: ").append(intervalos(perdidosDuraveis)).append('\n');
        } else {
            out.append("LSN ausentes: ").append(intervalos(abertos)).append('\n');
            out.append("Classificação da durabilidade INDETERMINADA: faltam os ficheiros de eventos.\n");
        }
        out.append("Mesmo LSN com conteúdo/metadados diferentes: ").append(intervalos(diferentes)).append('\n');
        out.append("Classificação depende do histórico completo, incluindo eventos-referencia.txt após perda do disco.\n");
    }

    private static void replicacao(StringBuilder out, Map<String, Entrada> catalogo, List<Replica> replicas, int r) {
        out.append("\n2. Replicação final\n");
        Set<String> chunks = new TreeSet<>(catalogo.keySet());
        replicas.forEach(rep -> chunks.addAll(rep.chunks().keySet()));
        int menos = 0, igual = 0, mais = 0, fisicasMenos = 0, fisicasIgual = 0, fisicasMais = 0;
        for (String id : chunks) {
            Set<String> fisicas = new TreeSet<>(), validas = new TreeSet<>();
            for (Replica rep : replicas) if (rep.chunks().containsKey(id)) {
                fisicas.add(rep.id());
                if (rep.chunks().get(id)) validas.add(rep.id());
            }
            Entrada entrada = catalogo.get(id);
            Set<String> esperadas = entrada == null ? Set.of() : entrada.replicas();
            Set<String> ausentes = new TreeSet<>(esperadas), extra = new TreeSet<>(fisicas);
            ausentes.removeAll(fisicas); extra.removeAll(esperadas);
            out.append(id).append(";físicas=").append(fisicas).append(";hash/par válidos=").append(validas)
                .append(";catálogo=").append(new TreeSet<>(esperadas)).append(";ausentes=").append(ausentes)
                .append(";não catalogadas=").append(extra).append(entrada == null ? ";DESCONHECIDO" : "").append('\n');
            if (entrada != null) {
                if (fisicas.size() < r) fisicasMenos++; else if (fisicas.size() == r) fisicasIgual++; else fisicasMais++;
                if (validas.size() < r) menos++; else if (validas.size() == r) igual++; else mais++;
            }
        }
        out.append("Chunks conhecidos com ficheiro .bin: <R=").append(fisicasMenos).append("; =R=")
            .append(fisicasIgual).append("; >R=").append(fisicasMais).append('\n');
        out.append("Chunks conhecidos com cópias válidas: <R=").append(menos).append("; =R=")
            .append(igual).append("; >R=").append(mais).append('\n');
        out.append("Válida aqui significa par .bin/.hdr presente e hash do .bin correto; não verifica tag GCM.\n");
    }

    private static void ocupacao(StringBuilder out, List<Replica> replicas) {
        out.append("\n3. Ocupação\n");
        List<Double> percentagens = new ArrayList<>();
        for (Replica r : replicas) {
            out.append(r.id()).append(";usados=").append(r.usados()).append(";quota=");
            if (r.quota() == null) out.append("DESCONHECIDA;percentagem=INDETERMINADA");
            else {
                out.append(r.quota());
                if (r.quota() == 0) out.append(";percentagem=INDEFINIDA (quota zero)");
                else {
                    double p = 100.0 * r.usados() / r.quota();
                    percentagens.add(p);
                    out.append(String.format(Locale.ROOT, ";percentagem=%.3f%%", p));
                }
                if (r.usados() > r.quota()) out.append(";QUOTA EXCEDIDA");
            }
            out.append('\n');
        }
        if (percentagens.size() != replicas.size()) out.append("Desvio-padrão: INDETERMINADO (quotas em falta/zero).\n");
        else {
            double media = percentagens.stream().mapToDouble(Double::doubleValue).average().orElse(0);
            double variancia = percentagens.stream().mapToDouble(p -> (p - media) * (p - media)).average().orElse(0);
            out.append(String.format(Locale.ROOT, "Desvio-padrão populacional=%.3f pontos percentuais\n", Math.sqrt(variancia)));
        }
    }

    private static void reparacoes(StringBuilder out, Path falhas, List<Evento> eventos) throws IOException {
        out.append("\n4. Reparações\n");
        if (falhas == null) { out.append("INDETERMINADAS: falhas.txt não fornecido.\n"); return; }
        List<Evento> falhasLidas = new ArrayList<>();
        for (String linha : linhas(falhas)) {
            String[] c = linha.split(";", -1);
            try {
                if (c.length != 2 || c[0].isBlank()) throw new IllegalArgumentException();
                long instante = Long.parseLong(c[1]);
                if (instante < 0) throw new IllegalArgumentException();
                falhasLidas.add(new Evento(instante, "FALHA", c[0]));
            } catch (IllegalArgumentException e) { throw new IOException("Linha inválida em falhas.txt", e); }
        }
        falhasLidas.sort(Comparator.comparingLong(Evento::instante));
        for (int i = 0; i < falhasLidas.size(); i++) {
            Evento falha = falhasLidas.get(i);
            long fim = Long.MAX_VALUE;
            for (int j = i + 1; j < falhasLidas.size(); j++) if (falhasLidas.get(j).detalhe().equals(falha.detalhe())) {
                fim = falhasLidas.get(j).instante(); break;
            }
            long limite = fim;
            Evento morta = eventos.stream().filter(e -> e.tipo().equals("MORTA") && e.detalhe().equals(falha.detalhe())
                && e.instante() >= falha.instante() && e.instante() < limite).findFirst().orElse(null);
            out.append(falha.detalhe()).append(";falha=").append(falha.instante());
            if (morta == null) { out.append(";MORTA=N/D;reparação=N/D\n"); continue; }
            Set<String> afetados = new HashSet<>();
            for (Evento e : eventos) if (e.instante() <= morta.instante()) {
                String[] c = e.detalhe().split(";", -1);
                if (c.length >= 2 && c[1].equals(falha.detalhe())) {
                    if (e.tipo().equals("ACK")) afetados.add(c[0]);
                    if (e.tipo().equals("REMOVIDO") || e.tipo().equals("POSSE_FALHOU")) afetados.remove(c[0]);
                }
            }
            Map<String, Evento> pendentes = new HashMap<>();
            Set<String> reparados = new HashSet<>();
            Long primeira = null, ultimoAck = null;
            for (Evento e : eventos) if (e.instante() >= morta.instante() && e.instante() < limite) {
                String[] c = e.detalhe().split(";", -1);
                if (e.tipo().equals("REPARACAO") && c.length == 3 && afetados.contains(c[0])) {
                    if (primeira == null) primeira = e.instante();
                    pendentes.put(c[0] + ";" + c[2], e);
                } else if (e.tipo().equals("ACK") && c.length == 2 && pendentes.remove(e.detalhe()) != null) {
                    reparados.add(c[0]); ultimoAck = e.instante();
                }
            }
            out.append(";MORTA=").append(morta.instante()).append(";primeiro REPARACAO=").append(primeira == null ? "N/D" : primeira)
                .append(";último ACK correspondente=").append(ultimoAck == null ? "N/D" : ultimoAck)
                .append(";chunks reparados=").append(reparados.size()).append(";envios pendentes=").append(pendentes.size());
            if (primeira != null) out.append(";início após falha(ms)=").append(primeira - falha.instante());
            if (primeira != null && ultimoAck != null) out.append(";duração observada(ms)=").append(ultimoAck - primeira);
            out.append('\n');
        }
        out.append("Associação por chunks com ACK da réplica antes de MORTA e por par chunk/destino na reparação.\n")
            .append("Requer histórico completo; falhas sobrepostas podem partilhar reparações. ACK confirma um envio, não prova convergência global.\n");
    }

    private static void zeroKnowledge(StringBuilder out, List<Replica> replicas, Collection<Registo> registos) throws IOException {
        out.append("\n5. Zero-knowledge\n");
        Pesquisa pesquisa = new Pesquisa();
        for (Registo registo : registos) pesquisa.adicionar(registo);
        pesquisa.preparar();
        if (pesquisa.raiz.filhos.isEmpty()) {
            out.append("INDETERMINADO: nenhum texto de referência com mais de 8 caracteres Unicode.\n"); return;
        }
        int ficheiros = 0, ocorrencias = 0;
        for (Replica replica : replicas) try (var caminhos = Files.walk(replica.pasta())) {
            for (Path p : caminhos.sorted().toList()) {
                if (Files.isSymbolicLink(p)) throw new IOException("Snapshot contém ligação simbólica: " + p);
                if (!Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS)) continue;
                ficheiros++;
                long lsn = pesquisa.procurar(p);
                if (lsn != 0) {
                    ocorrencias++;
                    out.append("TEXTO EM CLARO;").append(replica.id()).append(';')
                        .append(replica.pasta().relativize(p)).append(";LSN=").append(lsn).append('\n');
                }
            }
        }
        out.append("Ficheiros analisados=").append(ficheiros).append(";ficheiros com ocorrências=").append(ocorrencias).append('\n');
        out.append("Pesquisa literal UTF-8 de janelas de 9 pontos de código, incluindo ficheiros binários e subpastas; não é uma prova criptográfica.\n");
    }

    /** Aho–Corasick: lê todos os bytes, incluindo sequências partidas entre blocos. */
    private static final class Pesquisa {
        private static final class No {
            final Map<Integer, No> filhos = new HashMap<>();
            No falha;
            long lsn;
        }
        final No raiz = new No();
        void adicionar(Registo registo) {
            int[] cp = registo.getTexto().codePoints().toArray();
            for (int i = 0; i + 9 <= cp.length; i++) {
                byte[] padrao = new String(cp, i, 9).getBytes(StandardCharsets.UTF_8);
                No no = raiz;
                for (byte b : padrao) no = no.filhos.computeIfAbsent(b & 255, ignorado -> new No());
                if (no.lsn == 0) no.lsn = registo.getLsn();
            }
        }
        void preparar() {
            raiz.falha = raiz;
            ArrayDeque<No> fila = new ArrayDeque<>();
            raiz.filhos.values().forEach(n -> { n.falha = raiz; fila.add(n); });
            while (!fila.isEmpty()) {
                No pai = fila.remove();
                for (var entrada : pai.filhos.entrySet()) {
                    No no = entrada.getValue(), falha = pai.falha;
                    int b = entrada.getKey();
                    while (falha != raiz && !falha.filhos.containsKey(b)) falha = falha.falha;
                    no.falha = falha.filhos.getOrDefault(b, raiz);
                    if (no.lsn == 0) no.lsn = no.falha.lsn;
                    fila.add(no);
                }
            }
        }
        long procurar(Path ficheiro) throws IOException {
            No no = raiz;
            try (InputStream in = Files.newInputStream(ficheiro)) {
                byte[] bloco = new byte[65536];
                int n;
                while ((n = in.read(bloco)) != -1) for (int i = 0; i < n; i++) {
                    int b = bloco[i] & 255;
                    while (no != raiz && !no.filhos.containsKey(b)) no = no.falha;
                    no = no.filhos.getOrDefault(b, raiz);
                    if (no.lsn != 0) return no.lsn;
                }
            }
            return 0;
        }
    }

    private static void integridade(StringBuilder out, List<Evento> eventos) {
        out.append("\n6. Integridade\n");
        Map<String, int[]> contagens = new TreeMap<>();
        for (Evento e : eventos) if (e.tipo().equals("INTEGRIDADE") || e.tipo().equals("POSSE_FALHOU")) {
            String[] campos = e.detalhe().split(";", -1);
            String replica = campos.length >= 2 ? campos[1] : "DESCONHECIDA";
            int[] n = contagens.computeIfAbsent(replica, ignorado -> new int[2]);
            n[e.tipo().equals("INTEGRIDADE") ? 0 : 1]++;
            out.append(e.instante()).append(';').append(e.tipo()).append(';').append(e.detalhe()).append('\n');
        }
        contagens.forEach((id, n) -> out.append(id).append(";INTEGRIDADE=").append(n[0]).append(";POSSE_FALHOU=").append(n[1]).append('\n'));
        if (contagens.isEmpty()) out.append("0 eventos nos ficheiros fornecidos.\n");
    }

    private static Replica replica(Path pasta) throws IOException {
        String nome = pasta.getFileName().toString();
        String id = nome.startsWith("dados-") ? nome.substring(6) : nome;
        Long quota = null;
        Path info = pasta.resolve("replica-info.txt");
        if (Files.exists(info)) {
            String[] c = Files.readString(info, StandardCharsets.UTF_8).strip().split(";", -1);
            try {
                if (c.length != 2 || c[0].isBlank() || (quota = Long.parseLong(c[1])) < 0)
                    throw new IllegalArgumentException();
                id = c[0];
            } catch (IllegalArgumentException e) { throw new IOException("replica-info.txt inválido: " + pasta, e); }
        }
        Map<String, Boolean> chunks = new TreeMap<>();
        long usados = 0;
        try (var caminhos = Files.list(pasta)) {
            for (Path p : caminhos.toList()) {
                Matcher m = BIN.matcher(p.getFileName().toString());
                if (!m.matches() || !Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS)) continue;
                usados = Math.addExact(usados, Files.size(p));
                String chunk = m.group(1);
                boolean par = Files.isRegularFile(pasta.resolve(chunk + ".hdr"), LinkOption.NOFOLLOW_LINKS);
                chunks.put(chunk, par && hash(p).equals(chunk));
            }
        }
        return new Replica(id, pasta, quota, Map.copyOf(chunks), usados);
    }

    private static String hash(Path p) throws IOException {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            try (InputStream in = Files.newInputStream(p)) {
                byte[] bloco = new byte[65536]; int n;
                while ((n = in.read(bloco)) != -1) md.update(bloco, 0, n);
            }
            return HexFormat.of().formatHex(md.digest());
        } catch (NoSuchAlgorithmException e) { throw new AssertionError(e); }
    }

    private static Map<String, Entrada> catalogo(Path p) throws IOException {
        Map<String, Entrada> entradas = new TreeMap<>();
        for (String linha : linhas(p)) try {
            String[] c = linha.split(";", -1);
            if (c.length != 6) throw new IllegalArgumentException();
            ChunkSelado chunk = new ChunkSelado(c[0], Long.parseLong(c[1]), Long.parseLong(c[2]), Long.parseLong(c[3]));
            EntradaCatalogo.Estado.valueOf(c[5]);
            Set<String> replicas = new TreeSet<>();
            if (!c[4].isEmpty()) for (String id : c[4].split(",", -1)) {
                if (id.isBlank() || !replicas.add(id)) throw new IllegalArgumentException();
            }
            if (entradas.putIfAbsent(c[0], new Entrada(chunk, Set.copyOf(replicas))) != null) throw new IllegalArgumentException();
        } catch (IllegalArgumentException e) { throw new IOException("catalogo.txt inválido", e); }
        long anterior = 0;
        for (Entrada e : entradas.values().stream().sorted(Comparator.comparingLong(e -> e.chunk().lsnDe())).toList()) {
            if (e.chunk().lsnDe() <= anterior) throw new IOException("Intervalos de catálogo sobrepostos");
            anterior = e.chunk().lsnAte();
        }
        return entradas;
    }

    private static Map<Long, Registo> log(Path p) throws IOException {
        Map<Long, Registo> registos = new TreeMap<>();
        long anterior = 0;
        for (String linha : linhas(p)) try {
            Registo registo = Registo.fromLine(linha);
            if (registo.getLsn() <= anterior) throw new IllegalArgumentException("LSN repetido ou fora de ordem");
            anterior = registo.getLsn();
            registos.put(registo.getLsn(), registo);
        } catch (IllegalArgumentException e) { throw new IOException("Log inválido: " + p, e); }
        return registos;
    }

    private static List<Evento> eventos(Path p) throws IOException {
        if (!Files.exists(p)) return List.of();
        List<Evento> eventos = new ArrayList<>();
        for (String linha : linhas(p)) try {
            String[] c = linha.split(";", 3);
            if (c.length != 3 || c[1].isBlank()) throw new IllegalArgumentException();
            long instante = Long.parseLong(c[0]);
            if (instante < 0) throw new IllegalArgumentException();
            eventos.add(new Evento(instante, c[1], c[2]));
        } catch (IllegalArgumentException e) { throw new IOException("Eventos inválidos: " + p, e); }
        return eventos;
    }

    /** Retira apenas sobreposição entre snapshots; conserva eventos repetidos dentro de um ficheiro. */
    private static List<Evento> juntarEventos(List<Evento> referencia, List<Evento> atuais) {
        List<Evento> resultado = new ArrayList<>(referencia);
        Map<Evento, Integer> sobreposicao = new HashMap<>();
        referencia.forEach(e -> sobreposicao.merge(e, 1, Integer::sum));
        for (Evento evento : atuais) {
            int n = sobreposicao.getOrDefault(evento, 0);
            if (n > 0) sobreposicao.put(evento, n - 1);
            else resultado.add(evento);
        }
        resultado.sort(Comparator.comparingLong(Evento::instante));
        return resultado;
    }

    private static List<String> linhas(Path p) throws IOException {
        if (!Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS)) throw new IOException("Ficheiro regular em falta: " + p);
        return Files.readAllLines(p, StandardCharsets.UTF_8).stream().filter(l -> !l.isBlank()).toList();
    }

    private static void pastaObrigatoria(Path p) throws IOException {
        if (!Files.isDirectory(p, LinkOption.NOFOLLOW_LINKS)) throw new IOException("Pasta em falta: " + p);
    }

    private static String intervalos(List<Long> valores) {
        if (valores.isEmpty()) return "0 registos []";
        List<String> intervalos = new ArrayList<>();
        long de = valores.get(0), ate = de;
        for (int i = 1; i < valores.size(); i++) {
            long valor = valores.get(i);
            if (ate != Long.MAX_VALUE && valor == ate + 1) ate = valor;
            else { intervalos.add(de == ate ? "" + de : de + ".." + ate); de = ate = valor; }
        }
        intervalos.add(de == ate ? "" + de : de + ".." + ate);
        return valores.size() + " registos " + intervalos;
    }
}

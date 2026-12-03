package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import tpf.EntradaCatalogo.Estado;

/**
 * Catalogo local: o monitor desta instancia protege entradas, R, revisao e versao.
 * Leitores usam o mesmo monitor dos escritores e recebem snapshots imutaveis.
 * Publica alteracoes em memoria apenas depois da escrita atomica; nao esperar
 * por futuros de rede mantendo este monitor.
 */
public final class Catalog {
    private static final String FORMATO_MANIFESTO = "TPF-MANIFESTO;1;";
    private final Path ficheiro;
    private final Path ficheiroVersao;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();
    private long versaoManifesto;
    private long revisao;
    private int fatorReplicacao = Wire.R;

    private record ConteudoManifesto(long versao, Map<String, EntradaCatalogo> entradas) { }

    public Catalog(Path pastaDados) throws IOException {
        Path pasta = pastaDados.toAbsolutePath();
        ficheiro = pasta.resolve("catalogo.txt");
        ficheiroVersao = pasta.resolve("manifesto-versao.txt");
        carregarVersao();
        carregar();
    }

    public synchronized EntradaCatalogo adicionar(ChunkSelado chunk) throws IOException {
        EntradaCatalogo existente = entradas.get(chunk.id());
        if (existente != null) {
            if (!existente.chunk().equals(chunk)) throw new IOException("Catalogo incompativel com o chunk " + chunk.id());
            return existente;
        }
        EntradaCatalogo entrada = new EntradaCatalogo(chunk, Set.of(), Estado.SELADO);
        guardarAlteracao(entrada);
        return entrada;
    }

    public synchronized EntradaCatalogo confirmar(String chunkId, String replica) throws IOException {
        validarReplica(replica);
        EntradaCatalogo atual = entradaObrigatoria(chunkId);
        if (atual.replicas().contains(replica)) return atual;
        Set<String> copias = new HashSet<>(atual.replicas());
        copias.add(replica);
        EntradaCatalogo nova = new EntradaCatalogo(atual.chunk(), copias, estadoDasCopias(copias, fatorReplicacao));
        guardarAlteracao(nova);
        return nova;
    }

    public synchronized EntradaCatalogo adicionarReplica(String chunkId, String replica) throws IOException {
        return confirmar(chunkId, replica);
    }

    public synchronized EntradaCatalogo removerReplica(String chunkId, String replica) throws IOException {
        validarReplica(replica);
        EntradaCatalogo atual = entradaObrigatoria(chunkId);
        if (!atual.replicas().contains(replica)) return atual;
        Set<String> copias = new HashSet<>(atual.replicas());
        copias.remove(replica);
        EntradaCatalogo nova = new EntradaCatalogo(atual.chunk(), copias, estadoDasCopias(copias, fatorReplicacao));
        guardarAlteracao(nova);
        return nova;
    }

    public synchronized Set<String> copias(String chunkId) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        return entrada == null ? Set.of() : entrada.replicas();
    }

    /** Replica desconhecida nao e contada. SUSPEITA continua a contar. */
    public Set<String> copiasNaoMortas(String chunkId, ReplicaRegistry registry) {
        // Nao mantem simultaneamente o monitor do Catalog e o do ReplicaRegistry.
        Set<String> naoMortas = registry.snapshot().stream()
            .filter(r -> r.estado() != HeartbeatMonitor.Estado.MORTA)
            .map(ReplicaRegistry.Replica::id).collect(Collectors.toSet());
        return copias(chunkId).stream().filter(naoMortas::contains).collect(Collectors.toUnmodifiableSet());
    }

    public synchronized List<EntradaCatalogo> chunksEntre(long lsnDe, long lsnAte) {
        if (lsnDe < 1 || lsnAte < lsnDe) throw new IllegalArgumentException("Intervalo de LSN invalido");
        return porLsn(entradas).stream()
            .filter(e -> e.chunk().lsnDe() <= lsnAte && e.chunk().lsnAte() >= lsnDe).toList();
    }

    public synchronized List<EntradaCatalogo> snapshot() { return porLsn(entradas); }
    public synchronized EntradaCatalogo entrada(String chunkId) { return entradas.get(chunkId); }
    public synchronized void removerChunk(String chunkId) throws IOException {
        if (!entradas.containsKey(chunkId)) return;
        Map<String, EntradaCatalogo> atualizadas = new LinkedHashMap<>(entradas);
        atualizadas.remove(chunkId);
        gravarAtomico(atualizadas);
        entradas.remove(chunkId);
        revisao++;
    }
    public synchronized long versaoManifesto() { return versaoManifesto; }
    public synchronized long revisao() { return revisao; }

    /** Conteudo em claro, para cifra no lider; nunca e enviado diretamente as replicas. */
    public synchronized byte[] paraManifesto() {
        return serializarManifesto(versaoManifesto, entradas);
    }

    /** Reconstroi e persiste o catalogo a partir de um manifesto ja autenticado. */
    public synchronized void deManifesto(byte[] dados) throws IOException {
        ConteudoManifesto recebido = analisarManifesto(dados);
        // Persistir primeiro o limite da versao impede regressao mesmo se a escrita
        // do catalogo falhar a seguir. Saltos de versao sao permitidos.
        if (recebido.versao() > versaoManifesto) atualizarVersao(recebido.versao());
        Map<String, EntradaCatalogo> normalizadas = normalizarEstados(recebido.entradas(), fatorReplicacao);
        gravarAtomico(normalizadas);
        entradas.clear();
        entradas.putAll(normalizadas);
        revisao++;
    }

    /** Cifra um snapshot coerente e reserva a versao em disco antes de o devolver. */
    public synchronized MensagemWire criarManifesto(ChunkCrypto crypto)
            throws IOException, GeneralSecurityException {
        if (versaoManifesto == Long.MAX_VALUE) throw new IOException("Versoes de manifesto esgotadas");
        long seguinte = versaoManifesto + 1;
        Sealed sealed = crypto.seal(serializarManifesto(seguinte, entradas));
        Base64.Encoder b64 = Base64.getEncoder();
        MensagemWire mensagem = new MensagemWire(MensagemWire.Tipo.MANIFESTO,
            List.of(Long.toString(seguinte), sealed.id(), Integer.toString(sealed.keyVersion()),
                b64.encodeToString(sealed.salt()), b64.encodeToString(sealed.nonce()),
                b64.encodeToString(sealed.ciphertext())));
        atualizarVersao(seguinte);
        return mensagem;
    }

    /** Valida sem aplicar, permitindo comparar varios manifestos antes da recuperacao. */
    public static byte[] abrirManifesto(MensagemWire mensagem, ChunkCrypto crypto)
            throws IOException, GeneralSecurityException {
        if (mensagem.tipo() != MensagemWire.Tipo.MANIFESTO)
            throw new IllegalArgumentException("Esperava MANIFESTO");
        List<String> campos = mensagem.campos();
        Base64.Decoder b64 = Base64.getDecoder();
        Sealed sealed = new Sealed(campos.get(1), Integer.parseInt(campos.get(2)),
            b64.decode(campos.get(3)), b64.decode(campos.get(4)), b64.decode(campos.get(5)));
        // ChunkCrypto.open verifica o hash antes da derivacao/decifra e autentica a tag GCM.
        byte[] dados = crypto.open(sealed);
        ConteudoManifesto conteudo = analisarManifesto(dados);
        if (conteudo.versao() != Long.parseLong(campos.get(0)))
            throw new GeneralSecurityException("Versao externa difere da versao autenticada do manifesto");
        return dados;
    }

    public synchronized void gravarAtomico() throws IOException { gravarAtomico(entradas); }

    private EntradaCatalogo entradaObrigatoria(String chunkId) throws IOException {
        EntradaCatalogo atual = entradas.get(chunkId);
        if (atual == null) throw new IOException("Chunk desconhecido no catalogo: " + chunkId);
        return atual;
    }

    private void guardarAlteracao(EntradaCatalogo entrada) throws IOException {
        Map<String, EntradaCatalogo> atualizado = new LinkedHashMap<>(entradas);
        atualizado.put(entrada.chunk().id(), entrada);
        validarIntervalos(atualizado);
        gravarAtomico(atualizado);
        entradas.put(entrada.chunk().id(), entrada);
        revisao++;
    }

    private void gravarAtomico(Map<String, EntradaCatalogo> dados) throws IOException {
        escreverAtomico(ficheiro, serializarEntradas(dados));
    }

    private void atualizarVersao(long versao) throws IOException {
        escreverAtomico(ficheiroVersao, versao + "\n");
        versaoManifesto = versao;
    }

    private static void escreverAtomico(Path destino, String texto) throws IOException {
        Path temporario = Files.createTempFile(destino.getParent(), destino.getFileName() + "-", ".tmp");
        try {
            Files.writeString(temporario, texto, StandardCharsets.UTF_8,
                StandardOpenOption.WRITE, StandardOpenOption.SYNC);
            Files.move(temporario, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            try { Files.deleteIfExists(temporario); }
            catch (IOException limpeza) { e.addSuppressed(limpeza); }
            throw e;
        }
    }

    private static String serializarEntradas(Map<String, EntradaCatalogo> dados) {
        StringBuilder texto = new StringBuilder();
        for (EntradaCatalogo entrada : porLsn(dados)) {
            ChunkSelado chunk = entrada.chunk();
            texto.append(chunk.id()).append(';').append(chunk.lsnDe()).append(';').append(chunk.lsnAte()).append(';')
                .append(chunk.tamanho()).append(';')
                .append(String.join(",", entrada.replicas().stream().sorted().toList())).append(';')
                .append(entrada.estado()).append('\n');
        }
        return texto.toString();
    }

    private static byte[] serializarManifesto(long versao, Map<String, EntradaCatalogo> dados) {
        return (FORMATO_MANIFESTO + versao + "\n" + serializarEntradas(dados)).getBytes(StandardCharsets.UTF_8);
    }

    private static ConteudoManifesto analisarManifesto(byte[] dados) throws IOException {
        if (dados == null) throw new IOException("Manifesto nulo");
        String texto;
        try {
            texto = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(dados)).toString();
        } catch (CharacterCodingException e) { throw new IOException("UTF-8 invalido no manifesto", e); }
        int fimCabecalho = texto.indexOf('\n');
        if (fimCabecalho < 0 || !texto.startsWith(FORMATO_MANIFESTO))
            throw new IOException("Formato de manifesto desconhecido");
        long versao;
        try {
            versao = Long.parseLong(texto.substring(FORMATO_MANIFESTO.length(), fimCabecalho));
            if (versao < 0) throw new NumberFormatException();
        } catch (NumberFormatException e) { throw new IOException("Versao de manifesto invalida", e); }
        Map<String, EntradaCatalogo> entradas = analisarEntradas(texto.substring(fimCabecalho + 1), "manifesto");
        return new ConteudoManifesto(versao, entradas);
    }

    private void carregarVersao() throws IOException {
        if (Files.notExists(ficheiroVersao)) return;
        try {
            versaoManifesto = Long.parseLong(Files.readString(ficheiroVersao, StandardCharsets.UTF_8).strip());
            if (versaoManifesto < 0) throw new NumberFormatException();
        } catch (NumberFormatException e) { throw new IOException("Versao persistida do manifesto invalida", e); }
    }

    private void carregar() throws IOException {
        if (Files.notExists(ficheiro)) return;
        String texto = Files.readString(ficheiro, StandardCharsets.UTF_8);
        Map<String, EntradaCatalogo> carregadas = normalizarEstados(analisarEntradas(texto, "catalogo.txt"), fatorReplicacao);
        if (!serializarEntradas(carregadas).equals(texto)) gravarAtomico(carregadas);
        entradas.putAll(carregadas);
    }

    private static Map<String, EntradaCatalogo> analisarEntradas(String texto, String origem) throws IOException {
        Map<String, EntradaCatalogo> resultado = new LinkedHashMap<>();
        // Uma ultima quebra de linha e aceite; linhas vazias no interior sao invalidas.
        String[] linhas = texto.isEmpty() ? new String[0] : texto.split("\n", -1);
        int total = linhas.length;
        if (total > 0 && linhas[total - 1].isEmpty()) total--;
        for (int i = 0; i < total; i++) {
            String linha = linhas[i];
            if (linha.endsWith("\r")) linha = linha.substring(0, linha.length() - 1);
            try {
                String[] campos = linha.split(";", -1);
                if (campos.length != 6) throw new IllegalArgumentException("Formato da linha");
                ChunkSelado chunk = new ChunkSelado(campos[0], Long.parseLong(campos[1]), Long.parseLong(campos[2]),
                    Long.parseLong(campos[3]));
                Set<String> copias = new HashSet<>();
                if (!campos[4].isEmpty()) {
                    for (String id : campos[4].split(",", -1)) {
                        validarReplica(id);
                        if (!copias.add(id)) throw new IllegalArgumentException("Copia repetida");
                    }
                }
                Estado estado = Estado.valueOf(campos[5]);
                EntradaCatalogo entrada = new EntradaCatalogo(chunk, copias, estado);
                if (resultado.putIfAbsent(chunk.id(), entrada) != null)
                    throw new IllegalArgumentException("Chunk repetido");
            } catch (IllegalArgumentException e) {
                throw new IOException("Entrada invalida em " + origem + " na linha " + (i + 1), e);
            }
        }
        validarIntervalos(resultado);
        return resultado;
    }

    private static void validarIntervalos(Map<String, EntradaCatalogo> dados) throws IOException {
        long anterior = 0;
        for (EntradaCatalogo entrada : porLsn(dados)) {
            if (entrada.chunk().lsnDe() <= anterior) throw new IOException("Intervalos de LSN sobrepostos no catalogo");
            anterior = entrada.chunk().lsnAte();
        }
    }

    private static Estado estadoDasCopias(Set<String> copias, int r) {
        return copias.size() >= Wire.acksParaDuravel(r) ? Estado.DURAVEL : Estado.SELADO;
    }

    public synchronized int fatorReplicacao() { return fatorReplicacao; }
    public synchronized int acksParaDuravel() { return Wire.acksParaDuravel(fatorReplicacao); }

    /** R e um parametro de execucao deste lider; a atualizacao do catalogo e atomica. */
    public synchronized void configurarR(int novoR) throws IOException {
        Wire.acksParaDuravel(novoR);
        if (novoR == fatorReplicacao) return;
        Map<String, EntradaCatalogo> atualizadas = normalizarEstados(entradas, novoR);
        gravarAtomico(atualizadas);
        entradas.clear(); entradas.putAll(atualizadas);
        fatorReplicacao = novoR;
        revisao++;
    }

    private static Map<String, EntradaCatalogo> normalizarEstados(Map<String, EntradaCatalogo> dados, int r) {
        Map<String, EntradaCatalogo> resultado = new LinkedHashMap<>();
        dados.forEach((id, e) -> resultado.put(id, new EntradaCatalogo(e.chunk(), e.replicas(), estadoDasCopias(e.replicas(), r))));
        return resultado;
    }
    private static void validarReplica(String id) {
        if (id == null || id.isBlank() || id.indexOf(',') >= 0 || id.indexOf(';') >= 0
                || id.codePoints().anyMatch(Character::isISOControl))
            throw new IllegalArgumentException("Identificador de replica invalido");
    }

    private static List<EntradaCatalogo> porLsn(Map<String, EntradaCatalogo> dados) {
        return dados.values().stream().sorted(Comparator.comparingLong(e -> e.chunk().lsnDe())).toList();
    }
}

package tpf;

import java.util.HashSet;
import java.util.Set;

/** Parâmetros de arranque e tópicos comuns ao líder e à réplica. */
public final class Wire {

    // Preenchido apenas durante a inicialização das constantes abaixo.
    private static final Set<String> PROPRIEDADES = new HashSet<>();

    public static final int CHUNK_MAX_BYTES = lerInteiroPositivo("tpf.chunkMaxBytes", 65536);
    public static final int PAD_BYTES = lerInteiroPositivo("tpf.padBytes", 4096);
    public static final long SELAGEM_MS = lerLong("tpf.selagemMs", 5000, 1, Long.MAX_VALUE);

    public static final int PORTO = (int) lerLong("tpf.porto", 8765, 1, 65535);
    public static final long PERIODO_HB_MS = lerLong("tpf.periodo", 2000, 1, Long.MAX_VALUE);
    public static final long SUSPEITA_MS = lerLong("tpf.suspeita", 6000, 1, Long.MAX_VALUE);
    public static final long MORTA_MS = lerLong("tpf.morta", 10000, 1, Long.MAX_VALUE);
    public static final long TOKEN_VALIDADE_MS = lerLong("tpf.tokenValidade", 600000, 1, Long.MAX_VALUE);
    public static final int R = lerInteiroPositivo("tpf.r", 3);
    public static final int W_MIN = lerInteiroPositivo("tpf.wMin", 2);
    public static final long ACK_TIMEOUT_MS = lerLong("tpf.ackTimeout", 4000, 1, Long.MAX_VALUE);
    public static final int MAX_RONDAS = lerInteiroPositivo("tpf.maxRondas", 3);
    public static final long RECONCILIACAO_MS = lerLong("tpf.reconciliacao", 5000, 1, Long.MAX_VALUE);
    public static final long MANIFESTO_MS = lerLong("tpf.manifesto", 10000, 1, Long.MAX_VALUE);
    public static final long ESPERA_MANIFESTO_MS = lerLong("tpf.esperaManifesto", 10000, 1, Long.MAX_VALUE);
    public static final int REPARACOES_POR_RONDA = lerInteiroPositivo("tpf.reparacoes", 20);
    public static final int DESAFIOS_POR_CHUNK = 8;
    public static final int DESAFIO_BYTES = 1024;
    public static final long MARGEM_BYTES = lerLong("tpf.margem", 65536, 0, Long.MAX_VALUE);
    public static final double ALFA = lerAlfa();
    public static final long BACKOFF_MIN_MS = lerLong("tpf.backoffMin", 1000, 1, Long.MAX_VALUE);
    public static final long BACKOFF_MAX_MS = lerLong("tpf.backoffMax", 30000, 1, Long.MAX_VALUE);

    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String TOPICO_CTL = "tpf-ctl";

    private Wire() {
    }

    public static String encode(MensagemWire.Tipo tipo, String... campos) {
        return new MensagemWire(tipo, java.util.List.of(campos)).encode();
    }

    public static MensagemWire decode(String mensagem) {
        return MensagemWire.decode(mensagem);
    }

    public static String topicReplica(String id) {
        return "tpf-r-" + id;
    }

    public static int acksParaDuravel() {
        return acksParaDuravel(R);
    }

    public static int acksParaDuravel(int r) {
        if (r < 1 || r < W_MIN) throw new IllegalArgumentException("R deve ser >= W_MIN (" + W_MIN + ")");
        return Math.max(W_MIN, r / 2 + 1);
    }

    /** Rejeita propriedades tpf.* que não pertencem a Wire nem ao processo que o usa. */
    public static void validarNomesPropriedades(String... adicionais) {
        Set<String> permitidas = Set.of(adicionais);
        for (String nome : System.getProperties().stringPropertyNames()) {
            if (nome.startsWith("tpf.") && !PROPRIEDADES.contains(nome) && !permitidas.contains(nome)) {
                throw new IllegalArgumentException("Propriedade JVM desconhecida: " + nome);
            }
        }
        if (W_MIN > R) {
            throw new IllegalArgumentException("tpf.wMin (" + W_MIN + ") não pode exceder tpf.r (" + R + ")");
        }
    }

    private static int lerInteiroPositivo(String propriedade, int predefinido) {
        return (int) lerLong(propriedade, predefinido, 1, Integer.MAX_VALUE);
    }

    private static long lerLong(String propriedade, long predefinido, long minimo, long maximo) {
        String valor = lerPropriedade(propriedade, Long.toString(predefinido));
        long numero;
        try {
            numero = Long.parseLong(valor);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Propriedade JVM inválida: " + propriedade + "='" + valor + "'", e);
        }
        if (numero < minimo || numero > maximo) {
            throw new IllegalArgumentException("Propriedade JVM fora do intervalo " + minimo + ".." + maximo
                    + ": " + propriedade + "='" + valor + "'");
        }
        return numero;
    }

    private static double lerAlfa() {
        String valor = lerPropriedade("tpf.alfa", "1.0");
        double alfa;
        try {
            alfa = Double.parseDouble(valor);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Propriedade JVM inválida: tpf.alfa='" + valor + "'", e);
        }
        if (!Double.isFinite(alfa) || alfa < 0) {
            throw new IllegalArgumentException("tpf.alfa deve ser um número finito não negativo: " + valor);
        }
        return alfa;
    }

    private static String lerPropriedade(String nome, String predefinido) {
        PROPRIEDADES.add(nome);
        return System.getProperty(nome, predefinido);
    }
}

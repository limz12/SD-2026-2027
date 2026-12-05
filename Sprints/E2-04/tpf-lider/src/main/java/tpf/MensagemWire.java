package tpf;

import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Mensagens de texto comuns aos dois processos, incluindo o protocolo E2-04. */
public record MensagemWire(Tipo tipo, List<String> campos) {
    public enum Tipo {
        OLA(1, 3), DESAFIO(1), PROVA(2), AUTENTICADO(1), SUB(1), PUB(2),
        HB(3, 6), STORE(3, 6), ACK(3),
        FETCH(2), DATA(7), DELETE(1), MANIFESTO(6),
        MANIFESTO_PEDIDO("MANIFESTO?", 1),
        INVENTARIO_PEDIDO("INVENTARIO?", 1), INVENTARIO(4),
        POSSE_PEDIDO("POSSE?", 5), POSSE(3);

        private final String codigo;
        private final int numeroCampos;
        private final int numeroCamposAlternativo;

        Tipo(int campos) { this(null, campos, campos); }
        Tipo(int campos, int alternativo) { this(null, campos, alternativo); }
        Tipo(String codigo, int campos) { this(codigo, campos, campos); }
        Tipo(String codigo, int campos, int alternativo) {
            this.codigo = codigo == null ? name() : codigo;
            numeroCampos = campos;
            numeroCamposAlternativo = alternativo;
        }
        public String codigo() { return codigo; }
        static Tipo deCodigo(String codigo) {
            for (Tipo tipo : values()) if (tipo.codigo.equals(codigo)) return tipo;
            throw new IllegalArgumentException("Tipo de mensagem desconhecido: " + codigo);
        }
    }

    public MensagemWire {
        Objects.requireNonNull(tipo, "tipo");
        campos = List.copyOf(campos);
        if (campos.size() != tipo.numeroCampos && campos.size() != tipo.numeroCamposAlternativo)
            throw new IllegalArgumentException("Numero de campos invalido para " + tipo.codigo());
        for (int i = 0; i < campos.size(); i++) {
            String campo = campos.get(i);
            boolean listaVazia = (tipo == Tipo.INVENTARIO && i == 3) || (tipo == Tipo.DATA && i == 6);
            boolean publicada = tipo == Tipo.PUB && i == 1;
            if ((campo.isBlank() && !listaVazia) || campo.codePoints().anyMatch(Character::isISOControl)
                    || (campo.indexOf(';') >= 0 && !publicada))
                throw new IllegalArgumentException("Campo " + (i + 1) + " invalido para " + tipo.codigo());
        }
        switch (tipo) {
            case FETCH -> hash(campos.get(1));
            case DATA -> {
                hash(campos.get(2)); cabecalho(campos, 3);
                // Um ficheiro truncado a zero bytes tambem deve chegar ao lider.
                Base64.getDecoder().decode(campos.get(6));
            }
            case DELETE -> hash(campos.get(0));
            case MANIFESTO -> {
                numero(campos.get(0), 1); hash(campos.get(1));
                cabecalho(campos, 2); base64(campos.get(5), -1);
            }
            case INVENTARIO -> {
                long n = numero(campos.get(2), 0);
                String[] ids = campos.get(3).isEmpty() ? new String[0] : campos.get(3).split(",", -1);
                if (n != ids.length) throw new IllegalArgumentException("Contagem de inventario incoerente");
                Set<String> unicos = new HashSet<>();
                for (String id : ids) {
                    hash(id);
                    if (!unicos.add(id)) throw new IllegalArgumentException("Chunk duplicado no inventario");
                }
            }
            case POSSE_PEDIDO -> {
                hash(campos.get(1));
                long inicio = numero(campos.get(2), 0);
                long comprimento = numero(campos.get(3), 1);
                if (inicio > Long.MAX_VALUE - comprimento)
                    throw new IllegalArgumentException("Intervalo de posse fora dos limites");
                base64(campos.get(4), -1);
            }
            case POSSE -> hash(campos.get(2));
            case HB -> {
                if (campos.size() == 6) for (int i = 1; i < 6; i++) numero(campos.get(i), 0);
            }
            case STORE -> {
                if (campos.size() == 6) {
                    hash(campos.get(0)); cabecalho(campos, 1);
                    long tamanho = numero(campos.get(4), 1);
                    if (base64(campos.get(5), -1).length != tamanho)
                        throw new IllegalArgumentException("Tamanho de STORE incoerente");
                }
            }
            default -> { }
        }
    }

    public String encode() { return tipo.codigo() + ";" + String.join(";", campos); }

    public static MensagemWire decode(String linha) {
        if (linha == null) throw new IllegalArgumentException("Mensagem nula");
        String[] partes = linha.split(";", 2);
        if (partes.length != 2) throw new IllegalArgumentException("Mensagem sem campos");
        Tipo tipo = Tipo.deCodigo(partes[0]);
        return new MensagemWire(tipo, List.of(partes[1].split(";", tipo == Tipo.PUB ? 2 : -1)));
    }

    /** Respostas sem campo de identidade, como MANIFESTO, usam a identidade da ligacao. */
    public void validarPublicacaoReplica(String idAutenticado) {
        switch (tipo) {
            case HB, ACK, DATA, INVENTARIO, POSSE -> {
                if (!campos.get(0).equals(idAutenticado))
                    throw new IllegalArgumentException("Identidade da mensagem difere da ligacao autenticada");
            }
            case MANIFESTO -> { }
            default -> throw new IllegalArgumentException("Mensagem nao autorizada em tpf-lider: " + tipo.codigo());
        }
    }

    private static void hash(String valor) {
        if (!valor.matches("[0-9a-f]{64}")) throw new IllegalArgumentException("SHA-256 hexadecimal invalido");
    }
    private static long numero(String valor, long minimo) {
        long n = Long.parseLong(valor);
        if (n < minimo) throw new IllegalArgumentException("Valor numerico fora do intervalo");
        return n;
    }
    private static byte[] base64(String valor, int tamanho) {
        byte[] bytes = Base64.getDecoder().decode(valor);
        if (bytes.length == 0 || (tamanho >= 0 && bytes.length != tamanho))
            throw new IllegalArgumentException("Comprimento binario invalido");
        return bytes;
    }
    private static void cabecalho(List<String> campos, int inicio) {
        if (numero(campos.get(inicio), 1) != 1)
            throw new IllegalArgumentException("Versao de chave nao suportada");
        base64(campos.get(inicio + 1), 32);
        base64(campos.get(inicio + 2), 12);
    }
}

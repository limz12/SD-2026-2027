package tpf;

import java.util.List;

/** Formato comum das mensagens de texto do sprint E2-03. */
public record MensagemWire(Tipo tipo, List<String> campos) {

    public enum Tipo {
        OLA(1, 3),
        DESAFIO(1),
        PROVA(2),
        AUTENTICADO(1),
        SUB(1),
        PUB(2),
        HB(3, 4),
        INVENTARIO(2, 4),
        STORE(3),
        ACK(3),
        FETCH(2),
        DATA(7),
        DELETE(1),
        MANIFESTO(6),
        MANIFESTO_Q(1),
        INVENTARIO_Q(1),
        POSSE_Q(5),
        POSSE(3);

        private final int numeroCampos;
        private final int numeroCamposAlternativo;

        Tipo(int numeroCampos) {
            this(numeroCampos, numeroCampos);
        }

        Tipo(int numeroCampos, int numeroCamposAlternativo) {
            this.numeroCampos = numeroCampos;
            this.numeroCamposAlternativo = numeroCamposAlternativo;
        }
    }

    public MensagemWire {
        campos = List.copyOf(campos);
        if (campos.size() != tipo.numeroCampos && campos.size() != tipo.numeroCamposAlternativo) {
            throw new IllegalArgumentException("Número de campos inválido para " + tipo);
        }
        for (int i = 0; i < campos.size(); i++) {
            String campo = campos.get(i);
            boolean inventarioVazio = tipo == Tipo.INVENTARIO && (i == 1 || i == 3);
            boolean mensagemPublicada = tipo == Tipo.PUB && i == 1;
            if ((campo.isBlank() && !inventarioVazio) || campo.indexOf('\r') >= 0 || campo.indexOf('\n') >= 0
                    || (campo.indexOf(';') >= 0 && !mensagemPublicada)) {
                throw new IllegalArgumentException("Campo " + (i + 1) + " inválido para " + tipo);
            }
        }
    }

    public String encode() {
        String nome = tipo.name();
        nome = nome.replace("MANIFESTO_Q", "MANIFESTO?");
        nome = nome.replace("INVENTARIO_Q", "INVENTARIO?");
        nome = nome.replace("POSSE_Q", "POSSE?");
        return nome + ";" + String.join(";", campos);
    }

    public static MensagemWire decode(String linha) {
        String[] partes = linha.split(";", 2);
        String nome = partes[0].replace("MANIFESTO?", "MANIFESTO_Q")
                .replace("INVENTARIO?", "INVENTARIO_Q")
                .replace("POSSE?", "POSSE_Q");
        Tipo tipo = Tipo.valueOf(nome);
        if (partes.length != 2) {
            throw new IllegalArgumentException("Mensagem sem campos: " + tipo);
        }

        // O segundo campo de PUB contém uma mensagem completa, incluindo os seus separadores.
        String[] campos = partes[1].split(";", tipo == Tipo.PUB ? 2 : -1);
        return new MensagemWire(tipo, List.of(campos));
    }
}

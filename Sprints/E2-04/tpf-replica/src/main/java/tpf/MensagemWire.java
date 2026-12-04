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
        HB(3, 4),   // HB;<id>;<usados>;<quota>[;<versaoManifesto>]
        INVENTARIO(2),
        STORE(3),
        ACK(3),
        FETCH(2),                     // FETCH;<pedido>;<chunkId>
        DATA(7),                      // DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>
        DELETE(1),                    // DELETE;<chunkId>
        MANIFESTO(6),                 // MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>
        MANIFESTO_QUERY(1),           // MANIFESTO?;<pedido>
        INVENTARIO_QUERY(1),          // INVENTARIO?;<pedido>
        INVENTARIO_RESP(4),           // INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...
        POSSE_QUERY(5),               // POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>
        POSSE_RESP(3);                // POSSE;<replica>;<pedido>;<sha256(nonce || bytes)>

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
            boolean inventarioVazio = tipo == Tipo.INVENTARIO && i == 1;
            boolean mensagemPublicada = tipo == Tipo.PUB && i == 1;
            if ((campo.isBlank() && !inventarioVazio) || campo.indexOf('\r') >= 0 || campo.indexOf('\n') >= 0
                    || (campo.indexOf(';') >= 0 && !mensagemPublicada)) {
                throw new IllegalArgumentException("Campo " + (i + 1) + " inválido para " + tipo);
            }
        }
    }

    public String encode() {
        return tipo.name() + ";" + String.join(";", campos);
    }

    public static MensagemWire decode(String linha) {
        String[] partes = linha.split(";", 2);
        Tipo tipo = Tipo.valueOf(partes[0]);
        if (partes.length != 2) {
            throw new IllegalArgumentException("Mensagem sem campos: " + tipo);
        }

        // O segundo campo de PUB contém uma mensagem completa, incluindo os seus separadores.
        String[] campos = partes[1].split(";", tipo == Tipo.PUB ? 2 : -1);
        return new MensagemWire(tipo, List.of(campos));
    }
}

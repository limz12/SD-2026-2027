package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.function.BiConsumer;
import tpf.MensagemWire.Tipo;

/** Operacoes autenticadas, executadas pela mesma fila que envia os ACK e HB. */
final class OperacoesReplica {
    private final String id;
    private final long quota;
    private final ArmazemReplica armazem;
    private final BiConsumer<String, String> eventos;

    OperacoesReplica(String id, long quota, ArmazemReplica armazem, BiConsumer<String, String> eventos) {
        this.id = id;
        this.quota = quota;
        this.armazem = armazem;
        this.eventos = eventos;
    }

    /** null significa que a operacao nao exige resposta ou que o chunk nao existe. */
    MensagemWire processar(MensagemWire mensagem) throws IOException {
        List<String> campos = mensagem.campos();
        return switch (mensagem.tipo()) {
            case STORE -> guardar(campos);
            case FETCH -> {
                ArmazemReplica.DadosChunk chunk = armazem.ler(campos.get(1));
                yield chunk == null ? null : new MensagemWire(Tipo.DATA, List.of(id, campos.get(0),
                    campos.get(1), chunk.versaoChave(), chunk.salt(), chunk.nonce(),
                    Base64.getEncoder().encodeToString(chunk.dados())));
            }
            case DELETE -> {
                if (armazem.apagar(campos.get(0))) eventos.accept("REMOVIDO", campos.get(0));
                yield null;
            }
            case MANIFESTO -> {
                if (armazem.guardarManifesto(mensagem)) eventos.accept("MANIFESTO", campos.get(0));
                yield null;
            }
            case MANIFESTO_PEDIDO -> armazem.manifesto();
            case INVENTARIO_PEDIDO -> inventario(campos.get(0));
            case POSSE_PEDIDO -> {
                String prova = armazem.provar(campos.get(1), Long.parseLong(campos.get(2)),
                    Long.parseLong(campos.get(3)), Base64.getDecoder().decode(campos.get(4)));
                yield prova == null ? null : new MensagemWire(Tipo.POSSE, List.of(id, campos.get(0), prova));
            }
            default -> throw new IOException("Mensagem inesperada do hub: " + mensagem.tipo().codigo());
        };
    }

    MensagemWire inventario(String pedido) throws IOException {
        List<String> chunks = armazem.inventario();
        return new MensagemWire(Tipo.INVENTARIO,
            List.of(id, pedido, Integer.toString(chunks.size()), String.join(",", chunks)));
    }

    MensagemWire heartbeat(long instante) throws IOException {
        return new MensagemWire(Tipo.HB, List.of(id, Long.toString(instante), Long.toString(quota),
            Long.toString(armazem.usados()), Integer.toString(armazem.inventario().size()),
            Long.toString(armazem.versaoManifesto())));
    }

    private MensagemWire guardar(List<String> campos) throws IOException {
        String chunkId = campos.get(0);
        String hdr;
        String dados;
        if (campos.size() == 6) {
            hdr = Base64.getEncoder().encodeToString(
                String.join(";", campos.subList(1, 4)).getBytes(StandardCharsets.UTF_8));
            dados = campos.get(5);
        } else {
            // Compativel com o emissor de STORE herdado do E2-03.
            hdr = campos.get(1);
            dados = campos.get(2);
        }
        ArmazemReplica.Resultado resultado = armazem.guardar(chunkId, hdr, dados);
        if (resultado == ArmazemReplica.Resultado.QUOTA) {
            eventos.accept("QUOTA", chunkId + " usados=" + armazem.usados() + " quota=" + quota);
            return null;
        }
        eventos.accept("STORE", chunkId + " " + resultado);
        // A resposta so existe depois de os dois ficheiros finais estarem gravados.
        return new MensagemWire(Tipo.ACK, List.of(id, chunkId, chunkId));
    }
}

package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RecoveryFilaTest {
    @TempDir Path pasta;
    @Test void recuperarAsyncNaoBloqueiaAFilaQueEntregaData() throws Exception {
        ChunkCrypto crypto = new ChunkCrypto(new byte[32]);
        Chunk chunk = new Chunk();
        for (int i = 1; i <= 3; i++) chunk.adicionar(new Registo(i, 123, "1", "2", "registo-" + i));
        Sealed sealed = crypto.seal(chunk.selar(4096));
        LinkedBlockingQueue<MensagemWire> pedidos = new LinkedBlockingQueue<>();
        try (EscritaReplicada escrita = new EscritaReplicada(pasta, crypto)) {
            escrita.catalogo().adicionar(new ChunkSelado(sealed.id(), 1, 3, sealed.ciphertext().length));
            for (String id : List.of("A", "B", "C")) {
                escrita.catalogo().confirmar(sealed.id(), id);
                escrita.registry().onHeartbeat(id, Wire.decode("HB;" + id + ";999;8000000;0;1;0"), 1000);
            }
            escrita.iniciar((t,m) -> {
                MensagemWire mensagem = Wire.decode(m);
                if (mensagem.tipo() == MensagemWire.Tipo.FETCH) pedidos.add(mensagem);
                return true;
            });
            escrita.aguardarFila().get(2, TimeUnit.SECONDS);
            var resultado = escrita.recuperar(1, 3);
            MensagemWire pedido = pedidos.poll(2, TimeUnit.SECONDS);
            assertNotNull(pedido);
            assertFalse(resultado.isDone());
            // A fila continua disponivel enquanto a recuperacao aguarda a rede.
            escrita.aguardarFila().get(1, TimeUnit.SECONDS);
            Base64.Encoder b = Base64.getEncoder();
            String data = Wire.encode(MensagemWire.Tipo.DATA, "A", pedido.campos().get(0), sealed.id(), "1",
                b.encodeToString(sealed.salt()), b.encodeToString(sealed.nonce()), b.encodeToString(sealed.ciphertext()));
            escrita.receber(new PubSubHub.Publicacao("A", data, () -> true));
            assertEquals(List.of(1L, 2L, 3L), resultado.get(2, TimeUnit.SECONDS).registos().stream().map(Registo::getLsn).toList());
            assertFalse(Files.exists(pasta.resolve("selados")));
            assertFalse(Files.exists(pasta.resolve("registos.log")));
        }
    }
}

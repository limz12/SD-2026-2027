package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RecoveryTest {
    @TempDir Path dados;
    @Test void manifestoRedondoERecuperacaoContornaCopiaCorrompida() throws Exception {
        byte[] chave = new byte[32];
        Chunk chunk = new Chunk();
        chunk.adicionar(new Registo(1, 100, "1", "2", "primeiro"));
        chunk.adicionar(new Registo(2, 101, "1", "2", "segundo"));
        Sealed sealed = new ChunkCrypto(chave).seal(chunk.selar(128));
        Catalog catalogo = new Catalog(dados);
        catalogo.adicionar(new ChunkSelado(sealed.id(), 1, 2, sealed.ciphertext().length));
        catalogo.confirmar(sealed.id(), "a"); catalogo.confirmar(sealed.id(), "b");
        byte[] manifesto = catalogo.paraManifesto();
        Catalog restaurado = new Catalog(java.nio.file.Files.createDirectory(dados.resolve("restaurado")));
        restaurado.deManifesto(manifesto);
        assertEquals(catalogo.snapshot(), restaurado.snapshot());

        ReplicaRegistry registry = new ReplicaRegistry(dados);
        registry.onHeartbeat("a", new MensagemWire(MensagemWire.Tipo.HB, List.of("a", "0", "100000", "0")));
        registry.onHeartbeat("b", new MensagemWire(MensagemWire.Tipo.HB, List.of("b", "0", "100000", "0")));
        registry.onHeartbeat("a", new MensagemWire(MensagemWire.Tipo.HB, List.of("a", "0", "100000", "0")));
        AtomicReference<Recovery> ref = new AtomicReference<>();
        Recovery recovery = new Recovery(dados, catalogo, registry, chave);
        ref.set(recovery);
        recovery.iniciar((topico, pedidoTexto) -> {
            String pedido = MensagemWire.decode(pedidoTexto).campos().get(0);
            String replica = topico.substring("tpf-r-".length());
            byte[] bin = replica.equals("a") ? new byte[]{1, 2, 3} : sealed.ciphertext();
            ref.get().onData(replica, List.of(replica, pedido, sealed.id(),
                    Integer.toString(sealed.keyVersion()),
                    Base64.getEncoder().encodeToString(sealed.salt()),
                    Base64.getEncoder().encodeToString(sealed.nonce()),
                    Base64.getEncoder().encodeToString(bin)));
            return true;
        });
        Recovery.Resultado resultado = recovery.recuperar(2, 2);
        assertEquals(List.of(2L), resultado.registos().stream().map(Registo::getLsn).toList());
        assertEquals("segundo", resultado.registos().get(0).getTexto());
        assertEquals(List.of("b"), resultado.replicas());
        assertEquals(1, resultado.falhas().size());
    }
}

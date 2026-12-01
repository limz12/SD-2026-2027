package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/** Serializa as escritas dos componentes do líder no ficheiro de eventos. */
final class EventosLider {
    private EventosLider() {
    }

    static synchronized void registar(Path caminho, String tipo, String detalhe) throws IOException {
        String linha = System.currentTimeMillis() + ";" + tipo + ";" + detalhe + "\n";
        ByteBuffer bytes = StandardCharsets.UTF_8.encode(linha);
        try (FileChannel canal = FileChannel.open(caminho, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            while (bytes.hasRemaining()) {
                if (canal.write(bytes) <= 0) throw new IOException("Escrita de evento sem progresso");
            }
            canal.force(true);
        }
    }
}

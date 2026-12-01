package tpf;

import java.nio.file.Files;
import java.nio.file.Path;

import io.github.cdimascio.dotenv.Dotenv;

public class EnvConfig {
    private static final Dotenv dotenv = Dotenv.configure()
            .directory(pastaConfiguracao())
            .ignoreIfMissing()
            .load();

    private static String pastaConfiguracao() {
        Path aPartirDoRepositorio = Path.of("Sprints/E2-03/tpf-lider/src/main/java/tpf");
        return Files.isDirectory(aPartirDoRepositorio)
                ? aPartirDoRepositorio.toString()
                : "src/main/java/tpf";
    }

    public static String get(String key) {
        String value = dotenv.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Variável em falta no .env: " + key);
        }
        return value;
    }
}

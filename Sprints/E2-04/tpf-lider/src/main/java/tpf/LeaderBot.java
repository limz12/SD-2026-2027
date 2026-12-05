
package tpf;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.util.List;

import net.dv8tion.jda.api.JDA;
import net.dv8tion.jda.api.JDABuilder;
import net.dv8tion.jda.api.entities.Guild;
import net.dv8tion.jda.api.entities.channel.concrete.TextChannel;
import net.dv8tion.jda.api.requests.GatewayIntent;

public final class LeaderBot {

    private static final String DATA_DIR_PROPERTY =
            "tpf.dataDir";

    private static final String NOME_CANAL_ARQUIVO =
            "arquivo";

    private LeaderBot() {
    }

    /**
     * Resolve a pasta persistente de dados.
     *
     * A configuração é obrigatória
     * e deve conter um caminho absoluto.
     */
    private static Path resolverPastaDados() {

        String valor =
                System.getProperty(DATA_DIR_PROPERTY);

        if (valor == null || valor.isBlank()) {

            throw new IllegalArgumentException(
                "É obrigatório definir -D"
                + DATA_DIR_PROPERTY
                + " com um caminho absoluto."
            );
        }

        Path pasta = Path.of(valor).normalize();

        if (!pasta.isAbsolute()) {

            throw new IllegalArgumentException(
                "tpf.dataDir deve conter "
                + "um caminho absoluto."
            );
        }

        return pasta;
    }

    /**
     * Encontra o único canal de texto
     * denominado arquivo no servidor configurado.
     *
     * O ID do canal é utilizado posteriormente
     * pelos listeners.
     */
    private static TextChannel procurarCanalArquivo(
            Guild guild) {

        List<TextChannel> canais =
                guild.getTextChannelsByName(
                    NOME_CANAL_ARQUIVO,
                    true
                );

        if (canais.size() != 1) {

            throw new IllegalStateException(
                "É necessário existir exatamente "
                + "um canal de texto #arquivo "
                + "no servidor configurado. "
                + "Encontrados: " + canais.size()
            );
        }

        return canais.get(0);
    }

    /** Deteta perda do catalogo ou uma recuperacao anterior interrompida. */
    static boolean precisaRecuperacaoTotal(Path dados) {
        return Files.exists(dados.resolve("recuperacao-total.pending"))
            || (Files.exists(dados.resolve("master.key")) && Files.notExists(dados.resolve("catalogo.txt")));
    }
    /** Nao gerar uma chave nova se ja existirem dados ou replicas registadas. */
    static void verificarChaveAusente(Path dados) throws IOException {
        Path chave = dados.resolve("master.key");
        if (!Files.notExists(chave, LinkOption.NOFOLLOW_LINKS)) return;
        Path log = dados.resolve("registos.log");
        Path eventos = dados.resolve("eventos-lider.txt");
        Path selados = dados.resolve("selados");
        boolean existemDados = Files.exists(dados.resolve("catalogo.txt"))
                || Files.exists(dados.resolve("recuperacao-total.pending"))
                || (Files.exists(dados.resolve("replicas.txt")) && Files.size(dados.resolve("replicas.txt")) > 0)
                || (Files.exists(log) && Files.size(log) > 0)
                || (Files.exists(eventos) && Files.size(eventos) > 0);
        if (Files.isDirectory(selados)) {
            try (var ficheiros = Files.list(selados)) { existemDados |= ficheiros.findAny().isPresent(); }
        }
        if (existemDados) throw new IOException("master.key ausente numa pasta com dados; arranque recusado");
    }

    /**
     * Apresenta erros de inicialização
     * sem expor a chave mestra.
     */
    private static void apresentarErro(
            String contexto,
            Throwable erro) {

        System.err.println(
            "ERRO: " + contexto
            + ": " + erro.getMessage()
        );

        for (Throwable extra : erro.getSuppressed()) {

            System.err.println(
                "ERRO ADICIONAL: "
                + extra.getMessage()
            );
        }
    }

    private static void fecharReplicacao(EscritaReplicada escrita, PubSubHub hub) {
        if (escrita != null) {
            try {
                escrita.close();
            } catch (IOException e) {
                apresentarErro("Falha ao fechar a escrita replicada", e);
            }
        }
        if (hub != null) {
            try {
                hub.stop(2000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                apresentarErro("Encerramento do hub interrompido", e);
            }
        }
    }

    private static int executar() {

        JDA jda = null;
        RegistoLog registoLog = null;
        RegistoService registoService = null;
        EscritaReplicada escritaReplicada = null;
        PubSubHub hub = null;

        boolean inicializado = false;

        try {

            /*
             * 1. Validar configuração.
             */
            Wire.validarNomesPropriedades(DATA_DIR_PROPERTY);

            Path pastaDados = resolverPastaDados();

            /*
             * 2. Validar ou criar a chave mestra.
             *
             * Mantida para os passos posteriores
             * de cifra e derivação de DEKs.
             */
            boolean recuperarTotal = precisaRecuperacaoTotal(pastaDados);
            verificarChaveAusente(pastaDados);
            MasterKey masterKey =
                    MasterKey.carregarOuCriar(
                        pastaDados.resolve("master.key")
                    );

            /*
             * 3. Recuperar o log existente.
             *
             * Um ficheiro inválido impede
             * o arranque.
             */
            escritaReplicada = new EscritaReplicada(pastaDados, masterKey);
            if (!recuperarTotal) escritaReplicada.catalogo().gravarAtomico();
            hub = new PubSubHub(pastaDados, escritaReplicada::receber);
            if (recuperarTotal) {
                escritaReplicada.prepararRecuperacao(hub::publish, hub.idsRegistados());
                hub.arrancar();
                System.out.println("A recuperar catalogo e registos a partir das replicas...");
                try {
                    escritaReplicada.recuperarTudo().get();
                } catch (java.util.concurrent.ExecutionException e) {
                    throw new IOException("Nao foi possivel concluir a recuperacao total", e.getCause());
                }
            }
            // O log so e aberto/bloqueado depois da eventual substituicao atomica.
            registoLog = new RegistoLog(pastaDados.resolve("registos.log"));
            registoService = new RegistoService(registoLog, masterKey, pastaDados, escritaReplicada::submeter,
                escritaReplicada.catalogo().snapshot().stream().map(EntradaCatalogo::chunk).toList());
            if (!recuperarTotal) hub.arrancar();
            escritaReplicada.iniciar(hub::publish);
            System.out.println(
                "Chave mestra inicializada."
            );

            System.out.println(
                "Último LSN recuperado: "
                + registoService.getUltimoLsn()
            );

            /*
             * 5. Ler configuração Discord.
             */
            String token = EnvConfig.get("BOT_TOKEN");
            String guildId = EnvConfig.get("GUILD_ID");

            /*
             * 6. Iniciar JDA sem listeners.
             *
             * Assim, não são aceites pedidos
             * enquanto o canal ainda não
             * estiver identificado.
             */
            jda = JDABuilder.createDefault(token)
                    .enableIntents(
                        GatewayIntent.GUILD_MESSAGES,
                        GatewayIntent.MESSAGE_CONTENT
                    )
                    .build();

            jda.awaitReady();

            Guild guild = jda.getGuildById(guildId);

            if (guild == null) {

                throw new IllegalStateException(
                    "Servidor Discord não encontrado: "
                    + guildId
                );
            }

            /*
             * 7. Identificar o canal
             * pelo ID no servidor correto.
             */
            TextChannel arquivo =
                    procurarCanalArquivo(guild);

            String canalArquivoId = arquivo.getId();

            /*
             * 8. Injetar o mesmo serviço
             * nos dois pontos de entrada.
             */
            SlashCommandListener slashListener =
                    new SlashCommandListener(
                        registoService,
                        escritaReplicada,
                        hub,
                        guildId,
                        canalArquivoId
                    );

            ArquivoChannelListener arquivoListener =
                    new ArquivoChannelListener(
                        registoService,
                        guildId,
                        canalArquivoId
                    );

            jda.addEventListener(
                slashListener,
                arquivoListener
            );

            /*
             * 9. Registar os comandos.
             *
             * complete() permite detetar
             * falhas de configuração durante
             * o arranque.
             */
            guild.updateCommands()
                    .addCommands(
                        SlashCommandListener.comandos()
                    )
                    .complete();

            /*
             * 10. Preparar encerramento.
             */
            final JDA botFinal = jda;
            final RegistoService serviceFinal =
                    registoService;
            final EscritaReplicada escritaFinal = escritaReplicada;
            final PubSubHub hubFinal = hub;

            Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {

                    botFinal.shutdown();

                    try {

                        serviceFinal.close();

                    } catch (IOException e) {

                        apresentarErro(
                            "Falha no encerramento "
                            + "do serviço de registo",
                            e
                        );
                    } finally {
                        fecharReplicacao(escritaFinal, hubFinal);
                    }

                }, "encerramento-lider")
            );

            System.out.println(
                "LeaderBot online no servidor: "
                + guild.getName()
            );

            System.out.println(
                "Canal de arquivo: #"
                + arquivo.getName()
                + " (ID: " + canalArquivoId + ")"
            );

            System.out.println(
                "Serviço de registo local pronto. Hub WebSocket no porto " + Wire.PORTO
            );

            inicializado = true;
            return 0;

        } catch (IOException e) {

            apresentarErro(
                "Falha de inicialização dos ficheiros",
                e
            );

        } catch (ExceptionInInitializerError e) {

            apresentarErro(
                "Falha na inicialização da configuração",
                e.getCause() != null
                    ? e.getCause()
                    : e
            );

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();

            apresentarErro(
                "Arranque interrompido",
                e
            );

        } catch (RuntimeException e) {

            apresentarErro(
                "Falha no arranque do líder",
                e
            );

        } finally {

            if (!inicializado) {

                if (jda != null) {
                    jda.shutdown();
                }

                if (registoService != null) {

                    try {

                        registoService.close();

                    } catch (IOException e) {

                        apresentarErro(
                            "Falha ao fechar "
                            + "RegistoService",
                            e
                        );
                    }

                } else if (registoLog != null) {

                    try {

                        registoLog.close();

                    } catch (IOException e) {

                        apresentarErro(
                            "Falha ao fechar registos.log",
                            e
                        );
                    }
                }
                fecharReplicacao(escritaReplicada, hub);
            }
        }

        return 1;
    }

    public static void main(String[] args) {

        int resultado = executar();

        if (resultado != 0) {
            System.exit(resultado);
        }
    }
}


package tpf;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import net.dv8tion.jda.api.entities.Member;
import net.dv8tion.jda.api.entities.Message;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.InteractionHook;
import net.dv8tion.jda.api.interactions.commands.OptionType;
import net.dv8tion.jda.api.interactions.commands.build.CommandData;
import net.dv8tion.jda.api.interactions.commands.build.Commands;
import net.dv8tion.jda.api.interactions.commands.build.SubcommandData;
import net.dv8tion.jda.api.utils.FileUpload;

public final class SlashCommandListener extends ListenerAdapter {

    private static final Set<String> COMANDOS_ADMIN =
            Set.of(
                "config",
                "replica-token",
                "replica-remover",
                "rajada"
            );

    private final RegistoService registoService;
    private final EscritaReplicada escritaReplicada;
    private final Recovery recovery;
    private final PubSubHub hub;
    private final String guildId;
    private final String canalArquivoId;

    public SlashCommandListener(
            RegistoService registoService,
            EscritaReplicada escritaReplicada,
            Recovery recovery,
            PubSubHub hub,
            String guildId,
            String canalArquivoId) {

        this.registoService = Objects.requireNonNull(
            registoService,
            "RegistoService é obrigatório."
        );

        this.guildId = Objects.requireNonNull(
            guildId,
            "Guild ID obrigatório."
        );
        this.escritaReplicada = Objects.requireNonNull(escritaReplicada);
        this.recovery = Objects.requireNonNull(recovery);
        this.hub = Objects.requireNonNull(hub);

        this.canalArquivoId = Objects.requireNonNull(
            canalArquivoId,
            "ID do canal de arquivo obrigatório."
        );
    }

    /**
     * Definição dos comandos Discord.
     *
     * Os comandos ainda não implementados
     * mantêm as respostas provisórias.
     */
    public static List<CommandData> comandos() {

        return List.of(

            Commands.slash(
                "registar",
                "Regista um texto"
            ).addOption(
                OptionType.STRING,
                "texto",
                "Texto a registar",
                true
            ),

            Commands.slash(
                "estado",
                "Mostra o estado atual"
            ),

            Commands.slash(
                "config",
                "Configurações"
            ).addSubcommands(
                new SubcommandData(
                    "r",
                    "Define r"
                ).addOption(
                    OptionType.INTEGER,
                    "n",
                    "Valor de r",
                    true
                )
            ),

            Commands.slash(
                "recuperar",
                "Recupera intervalo"
            )
                .addOption(
                    OptionType.INTEGER,
                    "de",
                    "Início",
                    true
                )
                .addOption(
                    OptionType.INTEGER,
                    "ate",
                    "Fim",
                    true
                ),

            Commands.slash(
                "replica-token",
                "Gera token para réplica"
            ),

            Commands.slash(
                "replica-remover",
                "Remove uma réplica"
            ).addOption(
                OptionType.STRING,
                "id",
                "ID da réplica",
                true
            ),

            Commands.slash(
                "rajada",
                "Envia rajada de testes"
            )
                .addOption(
                    OptionType.INTEGER,
                    "n",
                    "Quantidade",
                    true
                )
                .addOption(
                    OptionType.INTEGER,
                    "intervaloms",
                    "Intervalo em ms",
                    true
                )
        );
    }

    /**
     * Confirma que a interação provém
     * do servidor e canal autorizados.
     */
    private boolean canalAutorizado(
            SlashCommandInteractionEvent event) {

        return event.isFromGuild()
                && event.getGuild() != null
                && guildId.equals(
                    event.getGuild().getId()
                )
                && canalArquivoId.equals(
                    event.getChannel().getId()
                );
    }

    @Override
    public void onSlashCommandInteraction(
            SlashCommandInteractionEvent event) {

        if (!canalAutorizado(event)) {

            responderErro(
                event,
                "Os comandos só podem ser usados "
                + "no canal **#arquivo** "
                + "do servidor configurado."
            );

            return;
        }

        String nome = event.getName();

        if (COMANDOS_ADMIN.contains(nome)
                && !isAdmin(event.getMember())) {

            responderErro(
                event,
                "Acesso negado: requer o papel "
                + "**admin-arquivo**."
            );

            return;
        }

        switch (nome) {

            case "registar" ->
                cmdRegistar(event);

            case "estado" ->
                responderAsync(event, false, () -> escritaReplicada.estado(hub)
                        .thenApply(SlashCommandListener::formatarEstado));

            case "config" ->
                cmdConfig(event);

            case "recuperar" ->
                cmdRecuperar(event);

            case "replica-token" ->
                responderAsync(event, true, () -> escritaReplicada.gerarToken(hub)
                        .thenApply(token -> "Token de uso único: `" + token + "`\n"
                                + "Validade: " + validadeToken() + ". Partilha-o em privado com o operador da réplica."));

            case "replica-remover" ->
                cmdReplicaRemover(event);

            case "rajada" ->
                cmdRajada(event);

            default ->
                responderErro(
                    event,
                    "Comando desconhecido."
                );
        }
    }

    /**
     * Trata /registar.
     *
     * O reconhecimento da interação
     * não controla a decisão de escrever.
     *
     * Mesmo quando o reconhecimento falha,
     * o pedido válido é submetido ao serviço.
     */
    private void cmdRegistar(
            SlashCommandInteractionEvent event) {

        var opcao = event.getOption("texto");

        if (opcao == null) {

            responderErro(
                event,
                "É obrigatório indicar o texto."
            );

            return;
        }

        String texto = opcao.getAsString();

        if (texto.isBlank()) {

            responderErro(
                event,
                "O `<texto>` não pode estar vazio."
            );

            return;
        }

        String autorId = event.getUser().getId();
        String canalId = event.getChannel().getId();

        /*
         * O reconhecimento é independente
         * da persistência.
         *
         * true: o Discord aceitou deferReply.
         * false: a confirmação não está disponível.
         */
        CompletableFuture<Boolean> reconhecimento =
                new CompletableFuture<>();

        event.deferReply(true).queue(

            hook -> reconhecimento.complete(true),

            erro -> {

                System.err.println(
                    "Falha ao reconhecer /registar. "
                    + "A escrita será tratada "
                    + "independentemente: "
                    + erro.getMessage()
                );

                reconhecimento.complete(false);
            }
        );

        /*
         * Submeter imediatamente a escrita.
         *
         * Não aguardar pelo callback de
         * sucesso de deferReply().
         *
         * A submissão é assíncrona.
         */
        registoService.registar(
            autorId,
            canalId,
            texto
        ).whenComplete((registo, erroEscrita) -> {

            /*
             * A conclusão do registo e o
             * reconhecimento do Discord podem
             * ocorrer em qualquer ordem.
             */
            reconhecimento.thenAccept(reconhecido -> {

                if (erroEscrita != null) {

                    Throwable causa =
                            causaReal(erroEscrita);

                    System.err.println(
                        "ERRO ao persistir /registar: "
                        + causa.getMessage()
                    );

                    if (reconhecido) {

                        event.getHook()
                            .sendMessage(
                                "Não foi possível "
                                + "confirmar o registo. "
                                + "A escrita não foi "
                                + "confirmada."
                            )
                            .queue(
                                sucesso -> {
                                    // Erro comunicado.
                                },
                                erro -> System.err.println(
                                    "Falha ao comunicar erro "
                                    + "de /registar: "
                                    + erro.getMessage()
                                )
                            );
                    }

                    return;
                }

                /*
                 * Aqui force(true) terminou
                 * com sucesso.
                 */
                long lsn = registo.getLsn();

                if (!reconhecido) {

                    /*
                     * O registo existe, mas não
                     * foi possível confirmar
                     * a interação Discord.
                     *
                     * Não repetir a escrita.
                     */
                    System.err.println(
                        "/registar persistido com LSN="
                        + lsn
                        + ", mas sem reconhecimento "
                        + "da interação Discord."
                    );

                    return;
                }

                /*
                 * Apenas confirmar depois
                 * da persistência durável.
                 */
                event.getHook()
                    .sendMessage(
                        "Registo confirmado. "
                        + "**LSN: " + lsn + "**"
                    )
                    .queue(

                        sucesso -> {
                            // Confirmação enviada.
                        },

                        erro -> {

                            /*
                             * A escrita já foi feita.
                             * Não criar outro registo.
                             */
                            System.err.println(
                                "/registar persistido "
                                + "com LSN=" + lsn
                                + ", mas falhou o envio "
                                + "da confirmação: "
                                + erro.getMessage()
                            );
                        }
                    );
            });
        });
    }

    /**
     * Obtém a causa da falha assíncrona.
     */
    private static Throwable causaReal(
            Throwable erro) {

        Throwable atual = erro;

        while (atual instanceof CompletionException
                && atual.getCause() != null) {

            atual = atual.getCause();
        }

        return atual;
    }

    private void cmdConfig(
            SlashCommandInteractionEvent event) {

        if (!"r".equals(event.getSubcommandName())) {
            return;
        }

        int n = event.getOption("n").getAsInt();

        if (n < 0) {

            responderErro(
                event,
                "`<n>` deve ser >= 0."
            );

            return;
        }

        responderAsync(event, false, () -> escritaReplicada.definirR(n)
                .thenApply(ok -> "R configurado para " + n + ". O reconciliador irá convergir."));
    }

    private void cmdRecuperar(
            SlashCommandInteractionEvent event) {

        int de = event.getOption("de").getAsInt();
        int ate = event.getOption("ate").getAsInt();

        if (de <= 0 || ate < de) {

            responderErro(
                event,
                "Intervalo inválido "
                + "(`de` > 0 e `ate` >= `de`)."
            );

            return;
        }

        responderAsync(event, false, () -> CompletableFuture.supplyAsync(() -> {
            try {
                Recovery.Resultado resultado = recovery.recuperarDetalhada(de, ate);
                return formatarRecuperacao(de, ate, resultado);
            } catch (java.io.IOException e) {
                throw new CompletionException(e);
            }
        }));
    }

    private static String formatarRecuperacao(long de, long ate, Recovery.Resultado resultado) {
        StringBuilder resposta = new StringBuilder("Recuperação LSN ")
                .append(de).append("–").append(ate)
                .append("\nRegistos recuperados: ").append(resultado.registos().size())
                .append("\nRéplicas usadas: ")
                .append(resultado.replicasUsadas().isEmpty() ? "nenhuma" : String.join(", ", resultado.replicasUsadas()));
        resposta.append("\nFalhas de integridade: ")
                .append(resultado.falhasIntegridade().isEmpty()
                        ? "nenhuma" : String.join(", ", resultado.falhasIntegridade()));
        resposta.append("\nLSN em falta: ")
                .append(resultado.lsnEmFalta().isEmpty() ? "nenhum" : String.join(", ", resultado.lsnEmFalta()));
        for (Registo registo : resultado.registos()) {
            resposta.append("\n\nLSN ").append(registo.getLsn())
                    .append(" | ").append(registo.getInstante())
                    .append(" | autor ").append(registo.getAutor())
                    .append(" | canal ").append(registo.getCanal())
                    .append("\n").append(registo.getTexto());
        }
        return resposta.toString();
    }

    private void cmdReplicaRemover(
            SlashCommandInteractionEvent event) {

        var opcao = event.getOption("id");
        if (opcao == null || opcao.getAsString().isBlank()) {

            responderErro(
                event,
                "O `<id>` não pode estar vazio."
            );

            return;
        }

        String id = opcao.getAsString();
        responderAsync(event, true, () -> escritaReplicada.removerReplica(hub, id)
                .thenApply(removida -> removida
                        ? "Autorização revogada para a réplica " + id + "."
                        : "Réplica não registada: " + id));
    }

    static String formatarEstado(EscritaReplicada.EstadoReplicacao estado) {
        Map<String, Integer> copiasPorReplica = new HashMap<>();
        int duraveis = 0;
        int subreplicados = 0;
        for (EntradaCatalogo chunk : estado.chunks()) {
            for (String id : chunk.replicas()) copiasPorReplica.merge(id, 1, Integer::sum);
            if (chunk.estado() == EntradaCatalogo.Estado.DURAVEL) duraveis++;
            if (chunk.subreplicado()) subreplicados++;
        }

        StringBuilder texto = new StringBuilder("Chunks | SELADO ")
                .append(estado.chunks().size() - duraveis)
                .append(" | DURAVEL ").append(duraveis)
                .append(" | SUBREPLICADO ").append(subreplicados).append('\n');
        Map<String, ReplicaRegistry.Replica> telemetria = new HashMap<>();
        for (ReplicaRegistry.Replica replica : estado.replicas()) telemetria.put(replica.id(), replica);
        if (estado.idsRegistados().isEmpty()) return texto.append("Sem réplicas registadas.").toString();

        for (String id : estado.idsRegistados().stream().sorted().toList()) {
            ReplicaRegistry.Replica replica = telemetria.get(id);
            texto.append(id).append(" | ");
            if (replica == null) {
                texto.append("MORTA | ocupação por reportar");
            } else {
                texto.append(replica.estado()).append(" | ")
                        .append(replica.usados()).append('/').append(replica.quota()).append(" bytes");
            }
            texto.append(" | chunks no catálogo ").append(copiasPorReplica.getOrDefault(id, 0)).append('\n');
        }
        return texto.toString();
    }

    private static String validadeToken() {
        long minuto = TimeUnit.MINUTES.toMillis(1);
        return Wire.TOKEN_VALIDADE_MS % minuto == 0
                ? Wire.TOKEN_VALIDADE_MS / minuto + " min" : Wire.TOKEN_VALIDADE_MS + " ms";
    }

    private void responderAsync(SlashCommandInteractionEvent event, boolean efemera,
                                Supplier<CompletableFuture<String>> operacao) {
        String comando = event.getName();
        event.deferReply(efemera).queue(hook -> operacao.get().whenComplete((resposta, erro) -> {
            if (erro != null) {
                System.err.println("Falha em /" + comando + " " + causaReal(erro).getClass().getSimpleName());
                enviarResposta(hook, "Não foi possível concluir /" + comando + ".", comando);
                return;
            }
            enviarResposta(hook, resposta, comando);
        }), erro -> System.err.println("Falha ao reconhecer /" + comando));
    }

    private static void enviarResposta(InteractionHook hook, String texto, String comando) {
        var mensagem = texto.length() <= Message.MAX_CONTENT_LENGTH
                ? hook.sendMessage(texto)
                : hook.sendFiles(FileUpload.fromData(texto.getBytes(StandardCharsets.UTF_8), "estado-replicacao.txt"));
        mensagem.setAllowedMentions(List.of()).queue(ignorado -> { },
                erro -> System.err.println("Falha ao enviar a resposta de /" + comando));
    }

    private void cmdRajada(
            SlashCommandInteractionEvent event) {

        int n = event.getOption("n").getAsInt();

        int intervaloMs =
                event.getOption("intervaloms").getAsInt();

        if (n <= 0 || intervaloMs < 0) {

            responderErro(
                event,
                "`<n>` deve ser > 0 e "
                + "`<intervaloMs>` >= 0."
            );

            return;
        }

        String autor = event.getUser().getId();
        String canal = event.getChannel().getId();
        event.deferReply(true).queue(hook ->
            CompletableFuture.runAsync(() -> {
                try {
                    for (int i = 1; i <= n; i++) {
                        registoService.registar(autor, canal, "Rajada " + i + " " + "x".repeat(160)).join();
                        if (i < n && intervaloMs > 0) Thread.sleep(intervaloMs);
                    }
                    hook.sendMessage("Rajada concluída: " + n + " registos.").queue();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    hook.sendMessage("Rajada interrompida.").queue();
                } catch (RuntimeException e) {
                    hook.sendMessage("Rajada interrompida por falha no registo.").queue();
                    System.err.println("Falha na rajada: " + e.getMessage());
                }
            }), erro -> System.err.println("Falha ao reconhecer rajada: " + erro.getMessage()));
    }

    private boolean isAdmin(Member member) {

        return member != null
                && member.getRoles()
                    .stream()
                    .anyMatch(
                        role -> role.getName()
                            .equalsIgnoreCase(
                                "admin-arquivo"
                            )
                    );
    }

    private void responderErro(
            SlashCommandInteractionEvent event,
            String mensagem) {

        event.reply(mensagem)
                .setEphemeral(true)
                .queue();
    }
}


package tpf;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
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
    private final PubSubHub hub;
    private final String guildId;
    private final String canalArquivoId;

    public SlashCommandListener(
            RegistoService registoService,
            EscritaReplicada escritaReplicada,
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
        this.hub = Objects.requireNonNull(hub);

        this.canalArquivoId = Objects.requireNonNull(
            canalArquivoId,
            "ID do canal de arquivo obrigatório."
        );
    }

    /**
     * Definição dos comandos Discord.
     *
     * Inclui os comandos de recuperacao e configuracao dinamica do E2-04.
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

        while ((atual instanceof CompletionException || atual instanceof ExecutionException)
                && atual.getCause() != null) {

            atual = atual.getCause();
        }

        return atual;
    }

    private void cmdConfig(SlashCommandInteractionEvent event) {
        if (!"r".equals(event.getSubcommandName())) {
            responderErro(event, "Subcomando de configuração desconhecido.");
            return;
        }
        var opcao = event.getOption("n");
        if (opcao == null) { responderErro(event, "É obrigatório indicar o valor de R."); return; }
        long n = opcao.getAsLong();
        if (n < Math.max(1, Wire.W_MIN) || n > Integer.MAX_VALUE) {
            responderErro(event, "R deve estar entre " + Math.max(1, Wire.W_MIN) + " e " + Integer.MAX_VALUE
                + " e não pode ser inferior a W_MIN.");
            return;
        }
        responderAsync(event, true, () -> escritaReplicada.configurarR((int) n).thenApply(r ->
            "R alterado para **" + r + "**. Durabilidade: **" + Wire.acksParaDuravel(r) + " ACK**. "
            + "O reconciliador vai repor ou remover cópias até ao novo valor; acompanha a convergência em /estado."));
    }

    private void cmdRecuperar(SlashCommandInteractionEvent event) {
        var inicio = event.getOption("de");
        var fim = event.getOption("ate");
        if (inicio == null || fim == null) {
            responderErro(event, "É obrigatório indicar os limites de e ate."); return;
        }
        long de = inicio.getAsLong(), ate = fim.getAsLong();
        if (de < 1 || ate < de) {
            responderErro(event, "Intervalo inválido: de deve ser >= 1 e ate deve ser >= de."); return;
        }
        responderAsync(event, false, () -> escritaReplicada.recuperar(de, ate)
            .thenApply(SlashCommandListener::formatarRecuperacao));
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
        Map<String, ReplicaRegistry.Replica> telemetria = new HashMap<>();
        for (ReplicaRegistry.Replica replica : estado.replicas()) telemetria.put(replica.id(), replica);
        int duraveis = 0, menos = 0, exatas = 0, mais = 0;
        for (EntradaCatalogo chunk : estado.chunks()) {
            int copias = 0;
            for (String id : chunk.replicas()) {
                copiasPorReplica.merge(id, 1, Integer::sum);
                ReplicaRegistry.Replica replica = telemetria.get(id);
                if (replica != null && replica.estado() != HeartbeatMonitor.Estado.MORTA) copias++;
            }
            if (chunk.estado() == EntradaCatalogo.Estado.DURAVEL) duraveis++;
            if (copias < estado.r()) menos++;
            else if (copias == estado.r()) exatas++;
            else mais++;
        }
        StringBuilder texto = new StringBuilder("R: ").append(estado.r()).append(" | W: ").append(estado.w())
            .append(" | Manifesto: v").append(estado.versaoManifesto()).append('\n')
            .append("Chunks | SELADO ").append(estado.chunks().size() - duraveis)
            .append(" | DURAVEL ").append(duraveis).append(" | SUBREPLICADO ").append(menos).append('\n')
            .append("Cópias não mortas | < R: ").append(menos).append(" | = R: ").append(exatas)
            .append(" | > R: ").append(mais).append('\n')
            .append("Reparações em curso: ").append(estado.reparacoesEmCurso()).append('\n');
        if (estado.idsRegistados().isEmpty()) return texto.append("Sem réplicas registadas.").toString();
        for (String id : estado.idsRegistados().stream().sorted().toList()) {
            ReplicaRegistry.Replica replica = telemetria.get(id);
            texto.append(id).append(" | ");
            if (replica == null) texto.append("MORTA | ocupação por reportar");
            else texto.append(replica.estado()).append(" | ").append(replica.usados()).append('/')
                .append(replica.quota()).append(" bytes | chunks reportados ").append(replica.nChunks())
                .append(" | manifesto v").append(replica.versaoManifesto());
            texto.append(" | chunks no catálogo ").append(copiasPorReplica.getOrDefault(id, 0)).append('\n');
        }
        return texto.toString();
    }

    static String formatarRecuperacao(Recovery.Resultado resultado) {
        return formatarRecuperacao(resultado, true);
    }

    private static String formatarRecuperacao(Recovery.Resultado resultado, boolean completa) {
        StringBuilder texto = new StringBuilder(completa ? "Recuperação concluída: " : "Resultado parcial: ")
            .append(resultado.registos().size()).append(" registos.\n");
        if (!resultado.registos().isEmpty()) texto.append("LSN devolvidos: ")
            .append(resultado.registos().get(0).getLsn()).append("..")
            .append(resultado.registos().get(resultado.registos().size() - 1).getLsn()).append('\n');
        List<String> usadas = resultado.replicasPorChunk().values().stream().distinct().sorted().toList();
        texto.append("Réplicas usadas: ").append(usadas.isEmpty() ? "nenhuma" : String.join(", ", usadas)).append('\n');
        texto.append("Falhas de integridade: ").append(resultado.falhasIntegridade().size()).append('\n');
        for (Recovery.FalhaIntegridade falha : resultado.falhasIntegridade()) texto.append("- ")
            .append(falha.replica()).append(" | chunk ").append(falha.chunkId()).append(" | ").append(falha.motivo()).append('\n');
        for (Registo registo : resultado.registos()) texto.append("\nLSN ").append(registo.getLsn())
            .append(" | instante ").append(registo.getInstante()).append(" | autor ").append(registo.getAutor())
            .append(" | canal ").append(registo.getCanal()).append('\n').append(registo.getTexto()).append('\n');
        return texto.toString();
    }

    static String formatarErro(String comando, Throwable erro) {
        Throwable causa = causaReal(erro);
        if (causa instanceof Recovery.RecuperacaoIncompletaException incompleta)
            return "Recuperação incompleta. " + incompleta.getMessage() + "\n\n" + formatarRecuperacao(incompleta.parcial(), false);
        if (causa instanceof IllegalArgumentException) return causa.getMessage();
        return "Não foi possível concluir /" + comando + ".";
    }
    private static String validadeToken() {
        long minuto = TimeUnit.MINUTES.toMillis(1);
        return Wire.TOKEN_VALIDADE_MS % minuto == 0
                ? Wire.TOKEN_VALIDADE_MS / minuto + " min" : Wire.TOKEN_VALIDADE_MS + " ms";
    }

    private void responderAsync(SlashCommandInteractionEvent event, boolean efemera,
                                Supplier<CompletableFuture<String>> operacao) {
        String comando = event.getName();
        event.deferReply(efemera).queue(hook -> {
            CompletableFuture<String> futuro;
            try { futuro = operacao.get(); }
            catch (RuntimeException e) { futuro = CompletableFuture.failedFuture(e); }
            futuro.whenComplete((resposta, erro) -> {
                if (erro != null) {
                    System.err.println("Falha em /" + comando + " " + causaReal(erro).getClass().getSimpleName());
                    enviarResposta(hook, formatarErro(comando, erro), comando);
                } else enviarResposta(hook, resposta, comando);
            });
        }, erro -> System.err.println("Falha ao reconhecer /" + comando));
    }

    static void enviarResposta(InteractionHook hook, String texto, String comando) {
        String nome = switch (comando) {
            case "recuperar" -> "registos-recuperados.txt";
            case "estado" -> "estado-replicacao.txt";
            default -> comando + ".txt";
        };
        var mensagem = texto.length() <= Message.MAX_CONTENT_LENGTH
            ? hook.sendMessage(texto)
            : hook.sendFiles(FileUpload.fromData(texto.getBytes(StandardCharsets.UTF_8), nome));
        mensagem.setAllowedMentions(List.of()).queue(ignorado -> {},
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

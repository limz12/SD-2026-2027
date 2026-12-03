package tpf;

import static org.junit.jupiter.api.Assertions.*;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import gnu.trove.map.hash.TLongObjectHashMap;
import net.dv8tion.jda.api.JDA;
import net.dv8tion.jda.api.entities.Guild;
import net.dv8tion.jda.api.entities.Member;
import net.dv8tion.jda.api.entities.Role;
import net.dv8tion.jda.api.entities.channel.unions.MessageChannelUnion;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.interactions.InteractionHook;
import net.dv8tion.jda.api.interactions.commands.OptionMapping;
import net.dv8tion.jda.api.interactions.commands.SlashCommandInteraction;
import net.dv8tion.jda.api.requests.restaction.WebhookMessageCreateAction;
import net.dv8tion.jda.api.requests.restaction.interactions.ReplyCallbackAction;
import net.dv8tion.jda.api.utils.FileUpload;
import net.dv8tion.jda.api.utils.data.DataObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ComandosDiscordTest {
    @TempDir Path pasta;
    record Saida(String texto, String ficheiro, byte[] bytes, boolean efemera, boolean mencoesBloqueadas) { }
    @FunctionalInterface interface Chamada { Object chamar(Object proxy, String metodo, Object[] args) throws Throwable; }
    @SuppressWarnings("unchecked") static <T> T proxy(Class<T> tipo, Chamada chamada) {
        return (T) Proxy.newProxyInstance(tipo.getClassLoader(), new Class<?>[] { tipo }, (p,m,a) -> {
            if (m.getName().equals("hashCode")) return System.identityHashCode(p);
            if (m.getName().equals("equals")) return p == a[0];
            if (m.getName().equals("toString")) return tipo.getSimpleName() + "-teste";
            return chamada.chamar(p, m.getName(), a);
        });
    }

    final class Ambiente implements AutoCloseable {
        final LinkedBlockingQueue<Saida> saidas = new LinkedBlockingQueue<>();
        final MasterKey chave = MasterKey.carregarOuCriar(pasta.resolve("master.key"));
        final ChunkCrypto crypto = new ChunkCrypto(chave.getBytes());
        final RegistoLog log = new RegistoLog(pasta.resolve("registos.log"));
        final EscritaReplicada escrita = new EscritaReplicada(pasta, chave);
        final PubSubHub hub = new PubSubHub(new InetSocketAddress("127.0.0.1", 0), pasta, escrita::receber, System::nanoTime);
        final RegistoService registos = new RegistoService(log, chave, pasta, escrita::submeter);
        final SlashCommandListener listener = new SlashCommandListener(registos, escrita, hub, "111", "222");
        final JDA jda = proxy(JDA.class, (p,m,a) -> { throw new UnsupportedOperationException(m); });
        final InteractionHook hook = proxy(InteractionHook.class, (p,m,a) -> {
            if (m.equals("sendMessage")) return acao(WebhookMessageCreateAction.class, false, a[0].toString(), List.of());
            if (m.equals("sendFiles")) {
                List<FileUpload> files = new ArrayList<>();
                if (a[0] instanceof Collection<?> c) for (Object f : c) files.add((FileUpload) f);
                else for (Object f : (Object[]) a[0]) files.add((FileUpload) f);
                return acao(WebhookMessageCreateAction.class, false, "", files);
            }
            throw new UnsupportedOperationException(m);
        });
        Sealed fonte;
        Ambiente() throws Exception {
            escrita.iniciar((t,m) -> {
                MensagemWire pedido = Wire.decode(m);
                if (pedido.tipo() == MensagemWire.Tipo.FETCH && fonte != null) {
                    Base64.Encoder b = Base64.getEncoder();
                    escrita.receber(new PubSubHub.Publicacao("A", Wire.encode(MensagemWire.Tipo.DATA, "A",
                        pedido.campos().get(0), fonte.id(), "1", b.encodeToString(fonte.salt()),
                        b.encodeToString(fonte.nonce()), b.encodeToString(fonte.ciphertext())), () -> true));
                }
                return true;
            });
            escrita.aguardarFila().get(3, TimeUnit.SECONDS);
        }
        @SuppressWarnings("unchecked")
        <T> T acao(Class<T> tipo, boolean deferida, String inicial, List<FileUpload> files) {
            String[] conteudo = { inicial }; boolean[] efemera = { false }, semMencoes = { false };
            return proxy(tipo, (p,m,a) -> {
                switch (m) {
                    case "setContent" -> conteudo[0] = a[0].toString();
                    case "setEphemeral" -> efemera[0] = (boolean) a[0];
                    case "setAllowedMentions" -> semMencoes[0] = ((Collection<?>) a[0]).isEmpty();
                    case "queue" -> {
                        if (deferida && conteudo[0].isEmpty()) {
                            if (a != null && a.length > 0) ((Consumer<InteractionHook>) a[0]).accept(hook);
                        } else {
                            String nome = null; byte[] bytes = null;
                            if (!files.isEmpty()) {
                                FileUpload f = files.get(0); nome = f.getName(); bytes = f.getData().readAllBytes(); f.close();
                            }
                            saidas.add(new Saida(conteudo[0], nome, bytes, efemera[0], semMencoes[0]));
                            if (a != null && a.length > 0 && a[0] != null) ((Consumer<Object>) a[0]).accept(null);
                        }
                        return null;
                    }
                    default -> throw new UnsupportedOperationException(m);
                }
                return p;
            });
        }
        void dados(long lsn, String texto) throws Exception {
            Chunk c = new Chunk(); c.adicionar(new Registo(lsn, 123, "1", "2", texto)); fonte = crypto.seal(c.selar(4096));
            escrita.catalogo().adicionar(new ChunkSelado(fonte.id(), lsn, lsn, fonte.ciphertext().length));
            escrita.catalogo().confirmar(fonte.id(), "A");
            escrita.registry().onHeartbeat("A", Wire.decode("HB;A;0;8000000"));
        }
        Saida comando(String nome, String sub, Map<String, Long> valores, boolean admin, String canal) throws Exception {
            Guild guild = proxy(Guild.class, (p,m,a) -> { if (m.equals("getId")) return "111"; throw new UnsupportedOperationException(m); });
            MessageChannelUnion channel = proxy(MessageChannelUnion.class, (p,m,a) -> {
                if (m.equals("getId")) return canal; throw new UnsupportedOperationException(m);
            });
            Role role = proxy(Role.class, (p,m,a) -> { if (m.equals("getName")) return "admin-arquivo"; throw new UnsupportedOperationException(m); });
            Member member = proxy(Member.class, (p,m,a) -> {
                if (m.equals("getRoles")) return admin ? List.of(role) : List.of(); throw new UnsupportedOperationException(m);
            });
            List<OptionMapping> options = valores.entrySet().stream().map(e -> new OptionMapping(DataObject.empty()
                .put("name", e.getKey()).put("type", 4).put("value", e.getValue()), new TLongObjectHashMap<>(), null, null)).toList();
            SlashCommandInteraction interaction = proxy(SlashCommandInteraction.class, (p,m,a) -> switch (m) {
                case "getName" -> nome;
                case "getSubcommandName" -> sub;
                case "getGuild" -> guild;
                case "isFromGuild" -> true;
                case "getChannel" -> channel;
                case "getMember" -> member;
                case "getOptions" -> options;
                case "getHook" -> hook;
                case "deferReply" -> acao(ReplyCallbackAction.class, true, "", List.of());
                case "reply" -> acao(ReplyCallbackAction.class, false, a == null || a.length == 0 ? "" : a[0].toString(), List.of());
                default -> throw new UnsupportedOperationException(m);
            });
            listener.onSlashCommandInteraction(new SlashCommandInteractionEvent(jda, 1, interaction));
            Saida resposta = saidas.poll(4, TimeUnit.SECONDS);
            assertNotNull(resposta, "Comando sem resposta: " + nome);
            return resposta;
        }
        @Override public void close() throws Exception { registos.close(); escrita.close(); }
    }

    @Test void configRExigePapelAdminECanalAutorizado() throws Exception {
        try (Ambiente a = new Ambiente()) {
            assertTrue(a.comando("config", "r", Map.of("n", 4L), false, "222").texto().contains("admin-arquivo"));
            assertTrue(a.comando("config", "r", Map.of("n", 4L), true, "999").texto().contains("#arquivo"));
            assertEquals(3, a.escrita.catalogo().fatorReplicacao());
            assertTrue(a.comando("config", "r", Map.of("n", 4L), true, "222").texto().contains("R alterado para **4**"));
            assertEquals(4, a.escrita.catalogo().fatorReplicacao());
        }
    }

    @Test void configRRejeitaZeroWMinIncompativelEInteiroQueTransborda() throws Exception {
        try (Ambiente a = new Ambiente()) {
            for (long n : List.of(0L, (long) Wire.W_MIN - 1, (long) Integer.MAX_VALUE + 1))
                assertTrue(a.comando("config", "r", Map.of("n", n), true, "222").texto().contains("W_MIN"));
            assertEquals(3, a.escrita.catalogo().fatorReplicacao());
        }
    }

    @Test void recuperarDevolveTextoOriginalEFonteParaUtilizadorDoCanal() throws Exception {
        try (Ambiente a = new Ambiente()) {
            String texto = "Olá @everyone, texto com `código` e duas linhas\nsegunda linha"; a.dados(1, texto);
            Saida resposta = a.comando("recuperar", null, Map.of("de", 1L, "ate", 1L), false, "222");
            assertTrue(resposta.texto().contains("Recuperação concluída"));
            assertTrue(resposta.texto().contains(texto)); assertTrue(resposta.texto().contains("Réplicas usadas: A"));
            assertTrue(resposta.texto().contains("Falhas de integridade: 0")); assertTrue(resposta.mencoesBloqueadas());
            assertNull(resposta.ficheiro());
        }
    }

    @Test void resultadoExtensoEEnviadoComoAnexoUtf8() throws Exception {
        try (Ambiente a = new Ambiente()) {
            String texto = "Mensagem agrícola com acentos. ".repeat(150); a.dados(1, texto);
            Saida resposta = a.comando("recuperar", null, Map.of("de", 1L, "ate", 1L), false, "222");
            assertEquals("registos-recuperados.txt", resposta.ficheiro());
            String ficheiro = new String(resposta.bytes(), StandardCharsets.UTF_8);
            assertTrue(ficheiro.contains(texto)); assertTrue(ficheiro.contains("Réplicas usadas: A")); assertTrue(resposta.mencoesBloqueadas());
        }
    }

    @Test void recuperacaoIncompletaIndicaLsnEmFaltaEResultadoParcial() throws Exception {
        try (Ambiente a = new Ambiente()) {
            a.dados(1, "um registo");
            String resposta = a.comando("recuperar", null, Map.of("de", 1L, "ate", 2L), false, "222").texto();
            assertTrue(resposta.contains("Recuperação incompleta")); assertTrue(resposta.contains("LSN em falta: 2"));
            assertTrue(resposta.contains("Resultado parcial: 1 registos")); assertFalse(resposta.contains("Recuperação concluída"));
        }
    }

    @Test void limitesLsnUsamLongEZeroERejeitado() throws Exception {
        try (Ambiente a = new Ambiente()) {
            assertTrue(a.comando("recuperar", null, Map.of("de", 0L, "ate", 1L), false, "222").texto().contains("Intervalo inválido"));
            a.dados(3000000001L, "LSN maior que int");
            assertTrue(a.comando("recuperar", null, Map.of("de", 3000000001L, "ate", 3000000001L), false, "222")
                .texto().contains("LSN 3000000001"));
        }
    }

    @Test void estadoMostraVersaoRContagensEReparacoes() throws Exception {
        try (Ambiente a = new Ambiente()) {
            String resposta = a.comando("estado", null, Map.of(), false, "222").texto();
            assertTrue(resposta.contains("R: 3 | W: 2 | Manifesto: v0"));
            assertTrue(resposta.contains("< R: 0 | = R: 0 | > R: 0")); assertTrue(resposta.contains("Reparações em curso: 0"));
        }
    }

    @Test void estadoContaSuspeitasEExcluiMortasDasCopias() {
        List<ReplicaRegistry.Replica> replicas = new ArrayList<>();
        for (String id : List.of("A", "B", "C", "D", "E")) replicas.add(new ReplicaRegistry.Replica(id,
            id.equals("E") ? HeartbeatMonitor.Estado.MORTA : id.equals("B") ? HeartbeatMonitor.Estado.SUSPEITA : HeartbeatMonitor.Estado.VIVA,
            8000000, 4096, 0, 0, 0, 1, 7, 1));
        List<EntradaCatalogo> chunks = List.of(
            new EntradaCatalogo(new ChunkSelado("a".repeat(64), 1, 2, 4096), Set.of("A", "B", "E"), EntradaCatalogo.Estado.DURAVEL),
            new EntradaCatalogo(new ChunkSelado("b".repeat(64), 3, 4, 4096), Set.of("A", "B", "C"), EntradaCatalogo.Estado.DURAVEL),
            new EntradaCatalogo(new ChunkSelado("c".repeat(64), 5, 6, 4096), Set.of("A", "B", "C", "D"), EntradaCatalogo.Estado.DURAVEL));
        String texto = SlashCommandListener.formatarEstado(new EscritaReplicada.EstadoReplicacao(
            Set.of("A", "B", "C", "D", "E", "Z"), replicas, chunks, 3, 2, 7, 2));
        assertTrue(texto.contains("< R: 1 | = R: 1 | > R: 1"));
        assertTrue(texto.contains("Reparações em curso: 2")); assertTrue(texto.contains("B | SUSPEITA"));
        assertTrue(texto.contains("Z | MORTA | ocupação por reportar"));
    }
}

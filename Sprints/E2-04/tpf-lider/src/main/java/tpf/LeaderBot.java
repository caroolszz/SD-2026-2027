package tpf;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.TreeMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import net.dv8tion.jda.api.JDA;
import net.dv8tion.jda.api.JDABuilder;
import net.dv8tion.jda.api.entities.Guild;
import net.dv8tion.jda.api.entities.Member;
import net.dv8tion.jda.api.entities.channel.middleman.MessageChannel;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.commands.OptionMapping;
import net.dv8tion.jda.api.interactions.commands.OptionType;
import net.dv8tion.jda.api.interactions.commands.build.Commands;
import net.dv8tion.jda.api.interactions.commands.build.OptionData;
import net.dv8tion.jda.api.interactions.commands.build.SubcommandData;
import net.dv8tion.jda.api.requests.GatewayIntent;
import net.dv8tion.jda.api.utils.FileUpload;

public class LeaderBot extends ListenerAdapter {

    /** Logger (SLF4J). A saída aparece na consola graças ao slf4j-simple do pom.xml. */
    private static final Logger log = LoggerFactory.getLogger(LeaderBot.class);

    /** Nome do canal monitorizado. */
    public static final String CANAL_ARQUIVO = "arquivo";

    /** Papel necessário para os comandos de administração. */
    public static final String PAPEL_ADMIN = "admin-arquivo";

    /**
     * Nomes dos comandos restritos a membros com o papel admin-arquivo.
     * Set.of(...) cria um conjunto imutável; .contains() é uma pesquisa rápida.
     * (Os comandos que não estão aqui, como /registar, são abertos a todos.)
     */
    private static final Set<String> COMANDOS_ADMIN =
            Set.of("config", "replica-token", "replica-remover", "rajada");

    /** Sufixo das respostas provisórias, para deixar claro que ainda é um esqueleto. */

    /**
     * O líder sem o Discord: caminho de escrita local (E2-02) + hub, réplicas, catálogo e
     * escrita replicada (E2-03). Este bot só traduz comandos para métodos do Lider.
     */
    private final Lider lider;

    /**
     * As rajadas correm numa thread própria: com intervalo > 0 podem demorar minutos e o
     * Discord exige resposta ao comando em menos de 3 s. Uma só thread = uma rajada de cada vez.
     */
    private final ExecutorService rajadas = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "rajada");
        t.setDaemon(true);
        return t;
    });

    public LeaderBot(Lider lider) {
        this.lider = lider;
    }

    // ------------------------------------------------------------------
    // Arranque
    // ------------------------------------------------------------------

    /**
     * Ponto de entrada. Corresponde ao mainClass configurado no exec-maven-plugin,
     * por isso "mvn compile exec:java" chama este método.
     *
     * "throws InterruptedException" existe por causa do jda.awaitReady(), que
     * bloqueia a thread atual e pode ser interrompido.
     */
    public static void main(String[] args) throws InterruptedException {
        // 1) Configuração: tenta ler o bot.properties da pasta onde o programa corre.
        Properties ficheiro = lerFicheiroConfig(Path.of("bot.properties"));

        String token = lerConfig("DISCORD_TOKEN", "token", ficheiro);
        String guildId = lerConfig("DISCORD_GUILD_ID", "guild.id", ficheiro);

        // Sem token ou sem ID do servidor não vale a pena continuar: avisa e termina
        if (token == null || guildId == null) {
            System.err.println("""
                    Falta configuração.
                    Defina as variáveis de ambiente DISCORD_TOKEN e DISCORD_GUILD_ID,
                    ou crie o ficheiro bot.properties (ver bot.properties.example).""");
            System.exit(1);
        }

        // 2) Pasta do líder: master.key, registos.log (continua o LSN), selados/, catalogo.txt,
        //    replicas.txt; e o hub WebSocket no porto Wire.PORTO.
        //    Se a master.key existir com tamanho errado, o registos.log estiver corrompido ou o
        //    porto estiver ocupado, o arranque é recusado ANTES de ligar ao Discord.
        Lider lider;
        try {
            lider = Lider.abrir(Path.of(Wire.PASTA), Wire.PORTO);
        } catch (IOException | RuntimeException e) {
            System.err.println("Arranque recusado: " + e.getMessage());
            System.exit(1);
            return;
        }
        // Ctrl+C: sela o chunk aberto, fecha o registos.log e o hub
        Runtime.getRuntime().addShutdownHook(new Thread(lider::close, "paragem"));

        // 3) Ligação ao Discord.
        JDA jda = JDABuilder.createLight(token,
                        GatewayIntent.GUILD_MESSAGES,
                        GatewayIntent.MESSAGE_CONTENT) // privileged intent ativado no Developer Portal
                .addEventListeners(new LeaderBot(lider)) // regista esta classe como ouvinte de eventos
                .build();                              // inicia a ligação (assíncrona: devolve logo)

        // build() não espera pela ligação; awaitReady() bloqueia até a JDA estar
        // totalmente ligada e com os servidores carregados.
        jda.awaitReady();

        // 4) Encontra o servidor de teste. Dá null se o bot não tiver sido convidado
        //    para esse servidor ou se o ID estiver errado.
        Guild guild = jda.getGuildById(guildId);
        if (guild == null) {
            log.error("O bot não está no servidor com ID {}. Verifique o guild.id e o convite.", guildId);
            jda.shutdown();
            System.exit(1);
        }

        // 5) Publica os slash commands nesse servidor.
        registarComandos(guild);
        log.info("LeaderBot online como {} no servidor '{}'.", jda.getSelfUser().getName(), guild.getName());

        // Nota: o main() acaba aqui, mas o processo NÃO termina. As threads da JDA
        // (websocket) continuam vivas e ficam a despachar eventos para os métodos on...().
    }

    /**
     * Regista os 7 comandos como guild commands (aparecem logo, ao contrário dos globais).
     *
     * updateCommands() SUBSTITUI toda a lista de comandos do bot neste servidor pela
     * lista dada: comandos que já não estejam aqui desaparecem do Discord.
     *
     * Os tipos e limites são validados pelo PRÓPRIO DISCORD, na caixa de escrita:
     * - OptionType.INTEGER: se o utilizador escrever "abc", pode escrever mas o Discord
     *   não deixa enviar (o pedido nem chega ao bot → sem spam, sem conversões no código).
     * - setMinValue(x): números abaixo de x também são bloqueados na inserção.
     * - setMaxLength(x): textos maiores que x caracteres são bloqueados na inserção.
     */
    private static void registarComandos(Guild guild) {
        guild.updateCommands().addCommands(
                // /registar texto:<texto>   — o "true" = obrigatório; máx. 1500 caracteres
                Commands.slash("registar", "Regista um texto no arquivo")
                        .addOptions(new OptionData(OptionType.STRING, "texto", "Texto a registar", true)
                                .setMaxLength(1500)),

                // /estado   — sem argumentos
                Commands.slash("estado", "Mostra o estado do arquivo"),

                // /config r n:<inteiro >= 1>   — "r" é um SUBCOMANDO (comando dentro do comando).
                // O argumento "n" pertence ao subcomando, não ao /config.
                Commands.slash("config", "Configuração do arquivo (admin)")
                        .addSubcommands(new SubcommandData("r", "Define o número de réplicas")
                                .addOptions(new OptionData(OptionType.INTEGER, "n", "Número de réplicas (>= 1)", true)
                                        .setMinValue(1))),

                // /recuperar de:<inteiro >= 0> ate:<inteiro >= 0>
                // (a regra de <= ate envolve DOIS campos, o Discord não a consegue verificar: fica no código)
                Commands.slash("recuperar", "Recupera os registos num intervalo")
                        .addOptions(
                                new OptionData(OptionType.INTEGER, "de", "Primeiro registo (>= 0)", true)
                                        .setMinValue(0),
                                new OptionData(OptionType.INTEGER, "ate", "Último registo (>= de)", true)
                                        .setMinValue(0)),

                Commands.slash("replica-token", "Gera um token para uma nova réplica (admin)"),

                // /replica-remover id:<texto>   — máx. 64 caracteres
                Commands.slash("replica-remover", "Remove uma réplica (admin)")
                        .addOptions(new OptionData(OptionType.STRING, "id", "Identificador da réplica", true)
                                .setMaxLength(64)),

                // /rajada n:<inteiro >= 1> intervalo_ms:<inteiro >= 0>
                // Os nomes das opções no Discord têm de ser minúsculos: intervaloMs -> intervalo_ms
                Commands.slash("rajada", "Envia uma rajada de registos de teste (admin)")
                        .addOptions(
                                new OptionData(OptionType.INTEGER, "n", "Número de registos (1 a 100000)", true)
                                        .setMinValue(1).setMaxValue(100_000),
                                new OptionData(OptionType.INTEGER, "intervalo_ms", "Intervalo entre registos em ms (>= 0)", true)
                                        .setMinValue(0))
        // queue(sucesso, erro): envia o pedido HTTP de forma assíncrona (não bloqueia)
        // e chama um dos dois callbacks quando o Discord responder.
        ).queue(
                cmds -> log.info("{} comandos registados no servidor.", cmds.size()),
                erro -> log.error("Falha a registar os comandos", erro)
        );
    }

    // ------------------------------------------------------------------
    // Slash commands
    // ------------------------------------------------------------------

    /**
     * Chamado pela JDA sempre que alguém executa um slash command neste servidor.
     *
     * Passos: (0) só aceitar comandos no #arquivo → (1) verificar permissões
     * → (2) ler os argumentos (já validados pelo Discord) e montar a resposta
     * → (3) responder. Os erros que sobram (ex.: de > ate) são lançados como
     * IllegalArgumentException e tratados num único catch no fim.
     *
     * IMPORTANTE: o Discord exige uma resposta (event.reply) em menos de 3 segundos,
     * senão o utilizador vê "A aplicação não respondeu". O /recuperar (E2-04) pode demorar mais:
     * por isso faz event.deferReply() e responde depois pelo event.getHook().
     */
    @Override
    public void onSlashCommandInteraction(SlashCommandInteractionEvent event) {
        String comando = event.getName();            // só o comando base, ex.: "config"
        String autor = event.getUser().getName();
        // getFullCommandName inclui o subcomando, ex.: "config r"
        log.info("Comando /{} de {}", event.getFullCommandName(), autor);

        // (0) Comandos só no #arquivo. Noutros canais o bot não executa nada.
        //     O Discord OBRIGA a responder a todas as interações (senão o utilizador vê
        //     "A aplicação não respondeu"), por isso damos um aviso efémero: só o autor
        //     o vê, o canal não fica com mensagens do bot.
        if (!CANAL_ARQUIVO.equals(event.getChannel().getName())) {
            log.info("Comando /{} ignorado: canal #{}", event.getFullCommandName(), event.getChannel().getName());
            event.reply("⛔ Os comandos só podem ser usados no #" + CANAL_ARQUIVO + ".")
                    .setEphemeral(true).queue();
            return;
        }

        // (1) Controlo de acesso: se o comando é de admin e o autor não tem o papel,
        //     responde de forma "efémera" (só o autor vê) e sai com return.
        if (COMANDOS_ADMIN.contains(comando) && !temPapelAdmin(event.getMember())) {
            event.reply("⛔ Não tens permissão para usar /" + comando
                            + ". É necessário o papel **" + PAPEL_ADMIN + "**.")
                    .setEphemeral(true).queue();
            return;
        }

        // Comandos com uma resposta própria (fora do switch, que só produz o texto "✅ ...")
        if (comando.equals("estado")) {
            // Por réplica: estado, usados/quota e n.º de chunks; no total: SELADO, DURAVEL, subreplicados
            event.reply(lider.estado()).queue();
            return;
        }
        if (comando.equals("recuperar")) {
            // E2-04: pedir os chunks às réplicas pode passar dos 3 s (FETCH + ACK_TIMEOUT_MS por cópia que
            // não responde) → deferReply ("a pensar…") e a resposta final sai na thread "rajada".
            long de = numero(event, "de");
            long ate = numero(event, "ate");
            if (de > ate) {
                event.reply("❌ Intervalo inválido: 'de' (" + de + ") tem de ser <= 'ate' (" + ate + ").")
                        .setEphemeral(true).queue();
                return;
            }
            event.deferReply().queue();
            rajadas.submit(() -> responderRecuperar(event, de, ate));
            return;
        }
        if (comando.equals("replica-token")) {
            // Resposta EFÉMERA: só quem executou o comando vê o token. É entregue à mão a quem vai
            // arrancar a réplica; o token nunca passa pelo hub antes do OLA.
            String token = lider.gerarToken();
            event.reply("🔑 Token de réplica (uso único, válido " + (Wire.TOKEN_VALIDADE_MS / 60000) + " min):\n"
                            + "`" + token + "`\n"
                            + "Arranque: `java -cp target/classes tpf.ReplicaService <id> ws://<lider>:"
                            + Wire.PORTO + " <quotaBytes> " + token + "`")
                    .setEphemeral(true).queue();
            return;
        }

        try {
            // (2) switch expression (Java 14+): cada ramo produz o texto da resposta.
            //     - "->" com expressão simples: o valor é a própria expressão.
            //     - "-> { ... yield valor; }": bloco com várias instruções; "yield" devolve o valor.
            //     - throw dentro de um ramo salta para o catch lá em baixo.
            String resposta = switch (comando) {
                case "registar" -> {
                    String texto = textoObrigatorio(event, "texto");
                    // Mesmo método que as mensagens do #arquivo e a /rajada. Só volta depois do fsync.
                    Registo r = lider.registar(autor, event.getChannel().getName(), texto);
                    yield "Registado com LSN **" + r.lsn() + "**";
                }
                case "config" -> {
                    // Só existe o subcomando "r"; qualquer outro é rejeitado por segurança.
                    if (!"r".equals(event.getSubcommandName())) {
                        throw new IllegalArgumentException("Subcomando desconhecido. Use /config r <n>.");
                    }
                    long n = numero(event, "n");   // o Discord já garantiu: inteiro >= 1
                    if (n > 16) throw new IllegalArgumentException("R tem de estar entre 1 e 16.");
                    int antes = lider.catalog().r();
                    lider.configR((int) n);
                    yield "R alterado de " + antes + " para **" + n + "**. O reconciliador converge nas próximas rondas"
                            + " (a cada " + Wire.RECONCILIACAO_MS + " ms)" + (n > antes ? ": repõe cópias." : n < antes
                            ? ": remove o excesso." : ".");
                }
                case "replica-remover" -> {
                    String id = textoObrigatorio(event, "id");
                    if (id.contains(" ")) {
                        throw new IllegalArgumentException("O id da réplica não pode conter espaços.");
                    }
                    if (!lider.removerReplica(id)) {
                        throw new IllegalArgumentException("Não há nenhuma réplica com o id " + id + ".");
                    }
                    yield "Réplica **" + id + "** removida: chave revogada, desligada e excluída da colocação."
                            + " As cópias que tinha são repostas pelo reconciliador quando ficar MORTA.";
                }
                case "rajada" -> {
                    int n = (int) numero(event, "n");               // já garantido: 1..100000
                    long intervalo = numero(event, "intervalo_ms"); // já garantido: >= 0 (0 = sem pausa)
                    MessageChannel canal = event.getChannel();
                    rajadas.submit(() -> executarRajada(canal, autor, n, intervalo));
                    yield "Rajada iniciada: " + n + " registos sintéticos, intervalo de " + intervalo + " ms";
                }
                // Rede de segurança: um comando registado mas sem ramo aqui.
                default -> throw new IllegalArgumentException("Comando desconhecido: /" + comando);
            };

            // (3a) Sucesso: resposta pública, visível a todos no canal.
            event.reply("✅ " + resposta).queue();

        } catch (IllegalArgumentException e) {
            // (3b) Erro do utilizador: resposta efémera (só ele a vê), não polui o canal.
            log.info("Argumentos inválidos em /{}: {}", event.getFullCommandName(), e.getMessage());
            event.reply("❌ " + e.getMessage()).setEphemeral(true).queue();
        } catch (IOException | RuntimeException e) {
            // (3c) Falha do líder (ex.: disco): o registo NÃO foi aceite e o LSN não foi consumido.
            log.error("Erro em /{}", event.getFullCommandName(), e);
            event.reply("❌ Erro interno: " + e.getMessage()).setEphemeral(true).queue();
        }
    }

    // ------------------------------------------------------------------
    // Mensagens no canal #arquivo
    // ------------------------------------------------------------------

    /**
     * Chamado pela JDA para cada mensagem recebida (precisa do intent GUILD_MESSAGES).
     * Funciona como um funil de filtros: cada "return" descarta o que não interessa.
     */
    @Override
    public void onMessageReceived(MessageReceivedEvent event) {
        if (event.getAuthor().isBot()) return;                 // ignora bots (incluindo o próprio) — evita ciclos infinitos
        if (!event.isFromGuild()) return;                      // ignora mensagens privadas
        if (!CANAL_ARQUIVO.equals(event.getChannel().getName())) return; // ignora outros canais

        // getContentRaw = texto exato como foi escrito (sem formatação resolvida).
        // Só vem preenchido porque ativámos o intent MESSAGE_CONTENT.
        String conteudo = event.getMessage().getContentRaw();
        if (conteudo.isBlank()) return;                        // ex.: só um anexo/imagem: nada para arquivar
        String autor = event.getAuthor().getName();
        log.info("Mensagem em #{} de {} ({} caracteres)", CANAL_ARQUIVO, autor, conteudo.length());

        // Mesmo caminho que /registar: LSN, registos.log + fsync, chunk aberto. Só depois responde.
        try {
            Registo r = lider.registar(autor, CANAL_ARQUIVO, conteudo);
            event.getMessage().reply("📥 Registado com LSN **" + r.lsn() + "**").queue();
        } catch (IOException | RuntimeException e) {
            log.error("Falha a registar mensagem de {}", autor, e);
            event.getMessage().reply("❌ Não foi possível registar a mensagem: " + e.getMessage()).queue();
        }
    }

    // ------------------------------------------------------------------
    // Rajada
    // ------------------------------------------------------------------

    /**
     * Injeta n registos sintéticos pelo MESMO método que /registar (lider.registar), com
     * uma pausa de intervaloMs entre eles. No fim publica no canal o intervalo de LSN usado.
     * Corre na thread "rajada", fora das threads da JDA.
     */
    private void executarRajada(MessageChannel canal, String autor, int n, long intervaloMs) {
        String marca = "rajada-" + System.currentTimeMillis();
        long primeiro = -1, ultimo = -1;
        try {
            for (int i = 1; i <= n; i++) {
                Registo r = lider.registar(autor, canal.getName(), textoSintetico(marca, i, n));
                if (primeiro < 0) primeiro = r.lsn();
                ultimo = r.lsn();
                if (intervaloMs > 0 && i < n) Thread.sleep(intervaloMs);
            }
            canal.sendMessage("✅ Rajada concluída: " + n + " registos, LSN " + primeiro + "–" + ultimo).queue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException e) {
            log.error("Rajada interrompida", e);
            canal.sendMessage("❌ Rajada interrompida depois do LSN " + ultimo + ": " + e.getMessage()).queue();
        }
    }

    /**
     * Resposta de /recuperar (thread "rajada", depois do deferReply). Até 1800 caracteres vai no texto;
     * acima disso os registos vão num anexo recuperados-&lt;de&gt;-&lt;ate&gt;.txt (uma linha por registo,
     * no formato do registos.log). Indica sempre as réplicas usadas e as falhas de integridade.
     */
    private void responderRecuperar(SlashCommandInteractionEvent event, long de, long ate) {
        try {
            Recovery.Resultado r = lider.recuperar(de, ate);
            StringBuilder cab = new StringBuilder();
            cab.append("♻️ **").append(r.registos().size()).append("** registos recuperados das réplicas (LSN ")
                    .append(de).append("–").append(ate).append(")\n");
            Map<String, Integer> porReplica = new TreeMap<>();
            for (String rep : r.replicaPorChunk().values()) porReplica.merge(rep, 1, Integer::sum);
            cab.append("Réplicas usadas (chunks): ").append(porReplica.isEmpty() ? "nenhuma" : porReplica).append('\n');
            cab.append("Falhas de integridade: ").append(r.falhasIntegridade().isEmpty() ? "nenhuma"
                    : String.join(", ", r.falhasIntegridade())).append('\n');
            if (!r.lsnEmFalta().isEmpty()) {
                cab.append("⚠️ LSN sem nenhuma cópia válida: ").append(String.join(", ", r.lsnEmFalta())).append('\n');
            }
            StringBuilder corpo = new StringBuilder();
            for (Registo x : r.registos()) corpo.append(x.paraLinha()).append('\n');
            if (cab.length() + corpo.length() + 10 <= 1900) {
                String texto = cab + (corpo.length() > 0 ? "```\n" + corpo + "```" : "");
                event.getHook().sendMessage(texto).queue();
            } else {
                byte[] anexo = corpo.toString().getBytes(StandardCharsets.UTF_8);
                event.getHook().sendMessage(cab + "Registos em anexo.")
                        .addFiles(FileUpload.fromData(anexo, "recuperados-" + de + "-" + ate + ".txt")).queue();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            log.error("Erro em /recuperar", e);
            event.getHook().sendMessage("❌ Erro interno: " + e.getMessage()).queue();
        }
    }

    /**
     * Texto sintético com Wire.RAJADA_TEXTO_BYTES caracteres ASCII (512 por omissão), para que
     * "/rajada 500 0" (~280 KB) encha vários chunks de 64 KB e os sele por tamanho.
     */
    static String textoSintetico(String marca, int i, int n) {
        StringBuilder sb = new StringBuilder();
        sb.append(marca).append(" registo ").append(i).append('/').append(n).append(' ');
        while (sb.length() < Wire.RAJADA_TEXTO_BYTES) sb.append("lorem ipsum dolor sit amet ");
        if (sb.length() > Wire.RAJADA_TEXTO_BYTES) sb.setLength(Math.max(Wire.RAJADA_TEXTO_BYTES, 1));
        return sb.toString();
    }

    // ------------------------------------------------------------------
    // Auxiliares
    // ------------------------------------------------------------------

    /**
     * Verifica se o membro tem o papel admin-arquivo (comparação pelo NOME do papel).
     * O membro pode ser null (ex.: comando fora de um servidor), e nesse caso nega.
     */
    private static boolean temPapelAdmin(Member membro) {
        return membro != null && membro.getRoles().stream()
                .anyMatch(r -> r.getName().equals(PAPEL_ADMIN));
    }

    /**
     * Lê uma opção de texto obrigatória e devolve-a sem espaços nas pontas.
     * Rejeita opção ausente ou só com espaços (isBlank).
     */
    private static String textoObrigatorio(SlashCommandInteractionEvent event, String nome) {
        OptionMapping opt = event.getOption(nome);
        if (opt == null || opt.getAsString().isBlank()) {
            throw new IllegalArgumentException("O argumento '" + nome + "' é obrigatório.");
        }
        return opt.getAsString().trim();
    }

    /**
     * Lê uma opção INTEGER. Não há conversão nem validação de formato aqui:
     * o Discord só deixa enviar o comando se o valor for um inteiro dentro do
     * setMinValue definido em registarComandos(), e entrega-o já como número.
     */
    private static long numero(SlashCommandInteractionEvent event, String nome) {
        OptionMapping opt = event.getOption(nome);
        if (opt == null) {   // não deve acontecer (opção obrigatória), mas fica a proteção
            throw new IllegalArgumentException("O argumento '" + nome + "' é obrigatório.");
        }
        return opt.getAsLong();
    }

    /**
     * Variável de ambiente tem prioridade; senão usa o ficheiro bot.properties.
     * Valores vazios ou só com espaços contam como "não definido" (devolve null).
     *
     * @param env     nome da variável de ambiente (ex.: DISCORD_TOKEN)
     * @param chave   chave equivalente no ficheiro (ex.: token)
     * @param ficheiro propriedades já carregadas do bot.properties
     */
    private static String lerConfig(String env, String chave, Properties ficheiro) {
        String v = System.getenv(env);
        if (v == null || v.isBlank()) v = ficheiro.getProperty(chave);
        return (v == null || v.isBlank()) ? null : v.trim();
    }

    /**
     * Carrega um ficheiro .properties (formato chave=valor).
     * Se não existir devolve vazio; se existir mas falhar a leitura, avisa e
     * devolve o que houver — o erro real aparecerá depois, como "Falta configuração".
     * O try-with-resources fecha o InputStream automaticamente.
     */
    private static Properties lerFicheiroConfig(Path caminho) {
        Properties p = new Properties();
        if (Files.exists(caminho)) {
            try (InputStream in = Files.newInputStream(caminho)) {
                p.load(in);
            } catch (IOException e) {
                System.err.println("Não foi possível ler " + caminho + ": " + e.getMessage());
            }
        }
        return p;
    }
}

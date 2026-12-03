package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.PrivateKey;
import java.time.Duration;
import java.util.Base64;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/**
 * Réplica voluntária: {@code ReplicaService <id> <url> <quotaBytes> [token]}.
 *
 * <pre>
 *   arranque   lê/cria o par Ed25519 em dados-&lt;id&gt;/, calcula usados (soma dos .bin)
 *   ligação    OLA;&lt;id&gt;;&lt;chavePublicaB64&gt;;&lt;token&gt;   (1.º registo)  |  OLA;&lt;id&gt;  (seguintes)
 *              ← DESAFIO;&lt;nonceB64&gt;
 *              PROVA;&lt;id&gt;;&lt;assinatura de "tpf-registo|" + id + "|" + nonceB64&gt;
 *              ← OK;&lt;id&gt;
 *              SUB;tpf-r-&lt;id&gt;   SUB;tpf-ctl
 *              PUB;tpf-lider;INVENTARIO;&lt;id&gt;;&lt;chunkId1&gt;,&lt;chunkId2&gt;,...
 *   a cada PERIODO_HB_MS   PUB;tpf-lider;HB;&lt;id&gt;;&lt;usados&gt;;&lt;quota&gt;
 *   STORE;&lt;chunkId&gt;;&lt;hdrB64&gt;;&lt;binB64&gt;  → grava (ATOMIC_MOVE) → PUB;tpf-lider;ACK;&lt;id&gt;;&lt;chunkId&gt;;&lt;sha256&gt;
 *   religação  backoff exponencial 1 s, 2 s, 4 s, ... até 30 s; volta a 1 s depois de uma ligação bem-sucedida
 * </pre>
 *
 * <p><b>Threads.</b> As callbacks do {@code java.net.http.WebSocket} só juntam os fragmentos e
 * passam cada mensagem completa à thread "trabalho" (uma só: STORE e usados nunca se misturam).
 * A thread "relogio" agenda os HB (que também saem pela "trabalho") e as religações. Os envios
 * passam por {@link #enviar}, que usa um lock próprio e espera pelo fim de cada envio, porque o
 * {@code WebSocket} do JDK não aceita um envio antes de o anterior terminar. O estado da
 * religação (atraso do backoff) é protegido pelo monitor do ReplicaService.
 */
public final class ReplicaService {

    private static final Pattern ID = Pattern.compile("[A-Za-z0-9_-]{1,64}");
    static final String MARCA_REGISTADA = "registada";

    /** Uma tentativa de ligação. Uma nova ligação = um objeto novo (as callbacks antigas ficam inertes). */
    private final class Ligacao implements WebSocket.Listener {
        volatile WebSocket ws;
        volatile boolean autenticada;
        volatile boolean terminada;
        private final StringBuilder parcial = new StringBuilder();

        @Override
        public void onOpen(WebSocket webSocket) {
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            parcial.append(data);   // mensagens grandes (STORE) chegam em vários fragmentos
            if (last) {
                String msg = parcial.toString();
                parcial.setLength(0);
                trabalho.execute(() -> tratar(this, msg));
            }
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            desligou(this, "código " + statusCode + (reason == null || reason.isEmpty() ? "" : " " + reason));
            return null;
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            desligou(this, error.toString());
        }
    }

    private final String id;
    private final URI url;
    private final String token;
    private final Path pasta;
    private final ParChaves chaves;
    private final Armazem armazem;
    private final EventosReplica eventos;
    private final HttpClient http = HttpClient.newHttpClient();

    private final ExecutorService trabalho = Executors.newSingleThreadExecutor(r -> daemon(r, "trabalho"));
    private final ScheduledExecutorService relogio = Executors.newSingleThreadScheduledExecutor(r -> daemon(r, "relogio"));

    private final Object envio = new Object();
    private volatile Ligacao atual;
    private long atrasoMs = Wire.BACKOFF_MIN_MS;   // só mexido em desligou()/autenticada(), sob o monitor
    private volatile boolean parada;

    ReplicaService(String id, URI url, long quota, String token, Path base) throws IOException, GeneralSecurityException {
        this.id = id;
        this.url = url;
        this.token = token;
        this.pasta = base.resolve("dados-" + id);
        Files.createDirectories(pasta);
        this.eventos = new EventosReplica(base.resolve("eventos-" + id + ".txt"), id);
        this.chaves = ParChaves.lerOuCriar(pasta);
        this.armazem = new Armazem(pasta, quota);
        eventos.registar("ARRANQUE", "chave=" + (chaves.gerado ? "gerada" : "existente") + " usados=" + armazem.usados()
                + " quota=" + quota + " chunks=" + armazem.inventario().size()
                + (Wire.FALHA.isEmpty() ? "" : " FALHA=" + Wire.FALHA));
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4) {
            System.err.println("Uso: ReplicaService <id> <url> <quotaBytes> [token]");
            System.err.println("  ex.: ReplicaService r1 ws://localhost:8765 8388608 TOKEN_DO_/replica-token");
            System.exit(2);
        }
        String id = args[0];
        if (!ID.matcher(id).matches()) {
            System.err.println("id inválido: só letras, dígitos, '-' e '_' (até 64)");
            System.exit(2);
        }
        long quota = Long.parseLong(args[2]);
        ReplicaService r = new ReplicaService(id, URI.create(args[1]), quota, args.length == 4 ? args[3] : null,
                Path.of(Wire.PASTA));
        Runtime.getRuntime().addShutdownHook(new Thread(r::parar, "paragem"));
        r.iniciar();
        Thread.currentThread().join();   // as threads "trabalho" e "relogio" fazem o resto
    }

    void iniciar() {
        relogio.scheduleAtFixedRate(this::heartbeat, Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
        ligar();
    }

    void parar() {
        parada = true;
        Ligacao l = atual;
        if (l != null && l.ws != null) {
            try {
                l.ws.sendClose(WebSocket.NORMAL_CLOSURE, "paragem").get(1, TimeUnit.SECONDS);
            } catch (Exception ignorada) {
                // a sair
            }
        }
        relogio.shutdownNow();
        trabalho.shutdownNow();
    }

    // ------------------------------------------------------------------
    // Ligação e religação
    // ------------------------------------------------------------------

    private void ligar() {
        if (parada) return;
        Ligacao l = new Ligacao();
        atual = l;
        http.newWebSocketBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .buildAsync(url, l)
                .whenComplete((ws, erro) -> {
                    if (erro != null) {
                        desligou(l, "falha a ligar: " + causa(erro));
                        return;
                    }
                    l.ws = ws;
                    trabalho.execute(() -> enviarOla(l));
                });
    }

    private void enviarOla(Ligacao l) {
        // Com a marca "registada" (1.º registo já aceite) usa só OLA;<id>, mesmo que o token ainda venha nos argumentos
        boolean primeiro = token != null && !Files.exists(pasta.resolve(MARCA_REGISTADA));
        enviar(l, primeiro ? "OLA;" + id + ";" + chaves.publicaB64() + ";" + token : "OLA;" + id);
    }

    /** Ligação perdida (ou nunca conseguida): agenda a próxima tentativa com backoff exponencial. */
    private synchronized void desligou(Ligacao l, String motivo) {
        if (l.terminada) return;   // onError e onClose podem chegar os dois
        l.terminada = true;
        if (l.autenticada) eventos.registar("DESLIGADO", motivo);
        if (l.ws != null) l.ws.abort();
        if (parada || atual != l) return;
        long atraso = atrasoMs;
        atrasoMs = Math.min(atrasoMs * 2, Wire.BACKOFF_MAX_MS);
        eventos.registar("RELIGAR", atraso + (l.autenticada ? "" : " (" + motivo + ")"));
        relogio.schedule(this::ligar, atraso, TimeUnit.MILLISECONDS);
    }

    private synchronized void autenticada(Ligacao l) {
        l.autenticada = true;
        atrasoMs = Wire.BACKOFF_MIN_MS;   // ligação bem-sucedida: o backoff volta ao mínimo
    }

    // ------------------------------------------------------------------
    // Mensagens recebidas (thread "trabalho")
    // ------------------------------------------------------------------

    private void tratar(Ligacao l, String msg) {
        if (l.terminada) return;
        String tipo = msg.contains(";") ? msg.substring(0, msg.indexOf(';')) : msg;
        try {
            switch (tipo) {
                case "DESAFIO" -> responderDesafio(l, msg.substring(msg.indexOf(';') + 1));
                case "OK" -> aposAutenticar(l);
                case "ERRO" -> {
                    String motivo = msg.substring(msg.indexOf(';') + 1);
                    eventos.registar("ERRO", "hub: " + motivo);
                    // A chave foi revogada (/replica-remover): com um token novo volta a fazer o 1.º registo
                    if (motivo.startsWith("id não registado")) Files.deleteIfExists(pasta.resolve(MARCA_REGISTADA));
                }
                case "STORE" -> store(l, msg);
                default -> { }   // tpf-ctl: usado a partir do próximo sprint
            }
        } catch (IOException | GeneralSecurityException | RuntimeException e) {
            eventos.registar("ERRO", tipo + ": " + e);
        }
    }

    private void responderDesafio(Ligacao l, String nonceB64) throws GeneralSecurityException {
        PrivateKey chave = chaves.privada;
        if (Wire.FALHA.equals("prova-outra-chave")) chave = Ed25519.gerarPar().getPrivate();   // experiência 1
        byte[] assinatura = Ed25519.assinar(chave, Ed25519.mensagemRegisto(id, nonceB64));
        enviar(l, "PROVA;" + id + ";" + Base64.getEncoder().encodeToString(assinatura));
    }

    private void aposAutenticar(Ligacao l) throws IOException {
        boolean primeiro = !Files.exists(pasta.resolve(MARCA_REGISTADA));
        if (primeiro) Files.writeString(pasta.resolve(MARCA_REGISTADA), "1\n");
        autenticada(l);
        eventos.registar("LIGADO", url + (primeiro && token != null ? " (1.º registo)" : ""));
        enviar(l, "SUB;" + Wire.topicoReplica(id));
        enviar(l, "SUB;" + Wire.TOPICO_CTL);
        enviar(l, pub("INVENTARIO;" + id + ";" + String.join(",", armazem.inventario())));
        enviar(l, pub("HB;" + id + ";" + armazem.usados() + ";" + armazem.quota()));   // 1.º HB logo
    }

    /** {@code STORE;<chunkId>;<hdrB64>;<binB64>}. O ACK só sai depois de os ficheiros estarem gravados. */
    private void store(Ligacao l, String msg) throws IOException {
        String[] p = msg.split(";", -1);
        if (p.length != 4) {
            eventos.registar("ERRO", "STORE mal formado");
            return;
        }
        String chunkId = p[1];
        byte[] hdr, bin;
        try {
            hdr = Base64.getDecoder().decode(p[2]);
            bin = Base64.getDecoder().decode(p[3]);
        } catch (IllegalArgumentException e) {
            eventos.registar("ERRO", "STORE " + chunkId + ": Base64 inválido");
            return;
        }
        Armazem.Resultado r = armazem.guardar(chunkId, hdr, bin);
        switch (r) {
            case GUARDADO -> {
                eventos.registar("STORE", chunkId + " " + bin.length + " B usados=" + armazem.usados());
                ack(l, chunkId, Armazem.sha256Hex(bin));
            }
            case JA_EXISTIA -> {
                eventos.registar("STORE", chunkId + " já existia (ACK sem reescrever)");
                ack(l, chunkId, chunkId);
            }
            case QUOTA -> eventos.registar("QUOTA", chunkId + " " + bin.length + " B não cabe: usados="
                    + armazem.usados() + " quota=" + armazem.quota());
            case HASH_ERRADO -> eventos.registar("ERRO", "STORE " + chunkId + ": SHA-256 do .bin diferente do chunkId");
            case ID_INVALIDO -> eventos.registar("ERRO", "STORE com chunkId inválido");
        }
    }

    private void ack(Ligacao l, String chunkId, String sha256) {
        String idAck = id;
        if (Wire.FALHA.equals("hash-errado")) {            // experiência 8
            sha256 = Armazem.sha256Hex(sha256.getBytes());
        } else if (Wire.FALHA.startsWith("id-falso:")) {   // experiência 9
            idAck = Wire.FALHA.substring("id-falso:".length());
        }
        enviar(l, pub("ACK;" + idAck + ";" + chunkId + ";" + sha256));
    }

    private void heartbeat() {
        Ligacao l = atual;
        if (l == null || !l.autenticada || l.terminada) return;
        trabalho.execute(() -> enviar(l, pub("HB;" + id + ";" + armazem.usados() + ";" + armazem.quota())));
    }

    private static String pub(String mensagem) {
        return "PUB;" + Wire.TOPICO_LIDER + ";" + mensagem;
    }

    /** Um envio de cada vez, à espera do fim (o WebSocket do JDK não aceita envios sobrepostos). */
    private void enviar(Ligacao l, String msg) {
        Exception falha = null;
        synchronized (envio) {   // lock próprio: as callbacks (desligou) nunca esperam por um envio
            if (l.terminada || l.ws == null) return;
            try {
                l.ws.sendText(msg, true).get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                falha = e;
            }
        }
        if (falha != null) desligou(l, "falha a enviar: " + causa(falha));
    }

    private static String causa(Throwable t) {
        while (t.getCause() != null) t = t.getCause();
        return t.getClass().getSimpleName() + (t.getMessage() == null ? "" : ": " + t.getMessage());
    }

    private static Thread daemon(Runnable r, String nome) {
        Thread t = new Thread(r, nome);
        t.setDaemon(true);
        return t;
    }
}

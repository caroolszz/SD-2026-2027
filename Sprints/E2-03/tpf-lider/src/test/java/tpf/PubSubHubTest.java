package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.Base64;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Hub verdadeiro (porto livre) e clientes WebSocket do JDK a fazer de réplicas, honestas ou não. */
class PubSubHubTest {

    private static final long VALIDADE = 600_000;

    @TempDir
    Path pasta;

    private PubSubHub hub;
    private int porto;
    private final AtomicLong agora = new AtomicLong(1_000_000);
    private final BlockingQueue<String> noLider = new LinkedBlockingQueue<>();
    private final HttpClient http = HttpClient.newHttpClient();

    /** Cliente de teste: guarda as mensagens recebidas e o fecho. */
    static final class Cliente implements WebSocket.Listener {
        final BlockingQueue<String> recebidas = new LinkedBlockingQueue<>();
        final CompletableFuture<Integer> fechou = new CompletableFuture<>();
        final StringBuilder parcial = new StringBuilder();
        WebSocket ws;

        @Override
        public CompletionStage<?> onText(WebSocket w, CharSequence data, boolean last) {
            parcial.append(data);
            if (last) {
                recebidas.add(parcial.toString());
                parcial.setLength(0);
            }
            w.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket w, int code, String reason) {
            fechou.complete(code);
            return null;
        }

        @Override
        public void onError(WebSocket w, Throwable error) {
            fechou.complete(-1);
        }

        void enviar(String m) {
            ws.sendText(m, true).join();
        }

        String receber() throws InterruptedException {
            String m = recebidas.poll(3, TimeUnit.SECONDS);
            if (m == null) throw new AssertionError("nada recebido em 3 s");
            return m;
        }

        boolean fechado() {
            try {
                fechou.get(3, TimeUnit.SECONDS);
                return true;
            } catch (Exception e) {
                return false;
            }
        }
    }

    @BeforeEach
    void arrancar() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            porto = s.getLocalPort();
        }
        ChavesReplicas chaves = new ChavesReplicas(pasta.resolve(Wire.FICHEIRO_REPLICAS));
        hub = new PubSubHub(new InetSocketAddress("127.0.0.1", porto), chaves, new Eventos(pasta.resolve("eventos.txt")),
                VALIDADE, (id, m) -> noLider.add(id + "|" + m), agora::get);
        hub.iniciar();
    }

    @AfterEach
    void parar() throws Exception {
        hub.stop(500);
    }

    private Cliente ligar() {
        Cliente c = new Cliente();
        c.ws = http.newWebSocketBuilder().buildAsync(URI.create("ws://127.0.0.1:" + porto), c).join();
        return c;
    }

    private static String b64(byte[] b) {
        return Base64.getEncoder().encodeToString(b);
    }

    private static String prova(KeyPair par, String id, String nonceB64) throws Exception {
        return "PROVA;" + id + ";" + b64(Ed25519.assinar(par.getPrivate(), Ed25519.mensagemRegisto(id, nonceB64)));
    }

    private static String nonce(String desafio) {
        assertTrue(desafio.startsWith("DESAFIO;"), desafio);
        return desafio.substring("DESAFIO;".length());
    }

    /** 1.º registo completo; devolve o cliente já autenticado. */
    private Cliente registar(String id, KeyPair par, String token) throws Exception {
        Cliente c = ligar();
        c.enviar("OLA;" + id + ";" + b64(par.getPublic().getEncoded()) + ";" + token);
        c.enviar(prova(par, id, nonce(c.receber())));
        assertEquals("OK;" + id, c.receber());
        return c;
    }

    private Cliente religar(String id, KeyPair par) throws Exception {
        Cliente c = ligar();
        c.enviar("OLA;" + id);
        c.enviar(prova(par, id, nonce(c.receber())));
        assertEquals("OK;" + id, c.receber());
        return c;
    }

    private String replicasTxt() throws Exception {
        Path f = pasta.resolve(Wire.FICHEIRO_REPLICAS);
        return Files.exists(f) ? Files.readString(f, StandardCharsets.UTF_8) : "";
    }

    private String eventos() throws Exception {
        return Files.readString(pasta.resolve("eventos.txt"), StandardCharsets.UTF_8);
    }

    private void recusado(Cliente c) throws Exception {
        assertTrue(c.receber().startsWith("ERRO;"));
        assertTrue(c.fechado(), "o hub devia ter desligado o cliente");
    }

    // ------------------------------------------------------------------
    // Registo
    // ------------------------------------------------------------------

    @Test
    void tokenValidoRegistaEGravaReplicasTxt() throws Exception {
        KeyPair par = Ed25519.gerarPar();
        registar("r1", par, hub.gerarToken());
        assertEquals("r1;" + b64(par.getPublic().getEncoded()) + "\n", replicasTxt());
        assertFalse(Files.exists(pasta.resolve(Wire.FICHEIRO_REPLICAS + ".tmp")));
    }

    @Test
    void tokenReutilizadoERecusado() throws Exception {
        String token = hub.gerarToken();
        registar("r1", Ed25519.gerarPar(), token);
        Cliente c = ligar();
        c.enviar("OLA;r2;" + b64(Ed25519.gerarPar().getPublic().getEncoded()) + ";" + token);
        recusado(c);
        assertFalse(replicasTxt().contains("r2;"));
    }

    @Test
    void tokenExpiradoERecusado() throws Exception {
        String token = hub.gerarToken();
        agora.addAndGet(VALIDADE);   // passaram 10 min
        Cliente c = ligar();
        c.enviar("OLA;r1;" + b64(Ed25519.gerarPar().getPublic().getEncoded()) + ";" + token);
        recusado(c);
        assertEquals("", replicasTxt());
    }

    @Test
    void tokenInventadoERecusado() throws Exception {
        Cliente c = ligar();
        c.enviar("OLA;r1;" + b64(Ed25519.gerarPar().getPublic().getEncoded()) + ";inventado");
        recusado(c);
    }

    /** PROVA assinada com outra chave: recusada, não regista e o token NÃO é consumido. */
    @Test
    void provaComOutraChaveNaoRegistaNemConsomeOToken() throws Exception {
        String token = hub.gerarToken();
        KeyPair certa = Ed25519.gerarPar(), outra = Ed25519.gerarPar();
        Cliente c = ligar();
        c.enviar("OLA;r1;" + b64(certa.getPublic().getEncoded()) + ";" + token);
        c.enviar(prova(outra, "r1", nonce(c.receber())));
        recusado(c);
        assertEquals("", replicasTxt());
        assertTrue(eventos().contains(";ERRO;PROVA inválida"));
        registar("r1", certa, token);   // o mesmo token continua válido
    }

    @Test
    void idJaRegistadoComOutraChaveERecusado() throws Exception {
        KeyPair par = Ed25519.gerarPar();
        registar("r1", par, hub.gerarToken());
        Cliente c = ligar();
        c.enviar("OLA;r1;" + b64(Ed25519.gerarPar().getPublic().getEncoded()) + ";" + hub.gerarToken());
        recusado(c);
        assertEquals("r1;" + b64(par.getPublic().getEncoded()) + "\n", replicasTxt());
    }

    // ------------------------------------------------------------------
    // Religação
    // ------------------------------------------------------------------

    @Test
    void replicaRegistadaVoltaComOlaSimples() throws Exception {
        KeyPair par = Ed25519.gerarPar();
        Cliente c1 = registar("r1", par, hub.gerarToken());
        c1.ws.sendClose(WebSocket.NORMAL_CLOSURE, "").join();
        religar("r1", par);
    }

    @Test
    void olaSimplesDeIdDesconhecidoERecusado() throws Exception {
        Cliente c = ligar();
        c.enviar("OLA;fantasma");
        recusado(c);
    }

    @Test
    void repetirAProvaDeUmaLigacaoAnteriorERecusado() throws Exception {
        KeyPair par = Ed25519.gerarPar();
        registar("r1", par, hub.gerarToken());
        // um atacante viu esta troca e guardou a PROVA
        Cliente honesta = ligar();
        honesta.enviar("OLA;r1");
        String provaAntiga = prova(par, "r1", nonce(honesta.receber()));
        honesta.enviar(provaAntiga);
        assertEquals("OK;r1", honesta.receber());

        Cliente atacante = ligar();
        atacante.enviar("OLA;r1");
        atacante.receber();               // DESAFIO com um nonce novo
        atacante.enviar(provaAntiga);     // não serve: foi assinada sobre outro nonce
        recusado(atacante);
    }

    @Test
    void provaAssinadaParaOutroIdERecusada() throws Exception {
        KeyPair par = Ed25519.gerarPar();
        registar("r1", par, hub.gerarToken());
        registar("r2", Ed25519.gerarPar(), hub.gerarToken());
        Cliente c = ligar();
        c.enviar("OLA;r2");
        String n = nonce(c.receber());
        // assinatura válida de r1, mas sobre "tpf-registo|r1|nonce": não prova que é r2
        String assinatura = b64(Ed25519.assinar(par.getPrivate(), Ed25519.mensagemRegisto("r1", n)));
        c.enviar("PROVA;r2;" + assinatura);
        recusado(c);
    }

    @Test
    void provaComIdDiferenteDoOlaERecusada() throws Exception {
        KeyPair par = Ed25519.gerarPar();
        registar("r1", par, hub.gerarToken());
        Cliente c = ligar();
        c.enviar("OLA;r1");
        c.enviar(prova(par, "r9", nonce(c.receber())));
        recusado(c);
    }

    @Test
    void umaSoTentativaPorDesafio() throws Exception {
        KeyPair par = Ed25519.gerarPar();
        registar("r1", par, hub.gerarToken());
        Cliente c = ligar();
        c.enviar("OLA;r1");
        String n = nonce(c.receber());
        c.enviar("PROVA;r1;" + b64(new byte[64]));   // errada
        recusado(c);
        assertTrue(n.length() > 40);   // 32 bytes em Base64 = 44 caracteres
    }

    // ------------------------------------------------------------------
    // Ordem das mensagens e autorização
    // ------------------------------------------------------------------

    @Test
    void subAntesDaProvaDesliga() throws Exception {
        registar("r1", Ed25519.gerarPar(), hub.gerarToken());
        Cliente c = ligar();
        c.enviar("OLA;r1");
        c.receber();
        c.enviar("SUB;tpf-r-r1");
        recusado(c);
        assertTrue(eventos().contains(";ERRO;SUB antes da PROVA"));
    }

    @Test
    void pubAntesDoOlaDesliga() throws Exception {
        Cliente c = ligar();
        c.enviar("PUB;tpf-lider;HB;r1;0;100");
        recusado(c);
        assertTrue(noLider.isEmpty());
    }

    @Test
    void segundoOlaDesliga() throws Exception {
        registar("r1", Ed25519.gerarPar(), hub.gerarToken());
        Cliente c = ligar();
        c.enviar("OLA;r1");
        c.receber();
        c.enviar("OLA;r1");
        recusado(c);
    }

    @Test
    void provaSemDesafioDesliga() throws Exception {
        Cliente c = ligar();
        c.enviar("PROVA;r1;" + b64(new byte[64]));
        recusado(c);
    }

    @Test
    void subscreverOTopicoDeOutraReplicaDesliga() throws Exception {
        Cliente c = registar("r1", Ed25519.gerarPar(), hub.gerarToken());
        c.enviar("SUB;tpf-r-r2");
        recusado(c);
        assertTrue(eventos().contains(";ERRO;SUB não autorizado em tpf-r-r2"));
    }

    @Test
    void publicarNoTopicoDeOutraReplicaDesliga() throws Exception {
        Cliente c = registar("r1", Ed25519.gerarPar(), hub.gerarToken());
        c.enviar("PUB;tpf-r-r2;STORE;x;y;z");
        recusado(c);
    }

    // ------------------------------------------------------------------
    // Encaminhamento
    // ------------------------------------------------------------------

    @Test
    void publishSoChegaAQuemSubscreveuEPubChegaAoLiderComOIdAutenticado() throws Exception {
        Cliente r1 = registar("r1", Ed25519.gerarPar(), hub.gerarToken());
        Cliente r2 = registar("r2", Ed25519.gerarPar(), hub.gerarToken());
        r1.enviar("SUB;tpf-r-r1");
        r1.enviar("SUB;tpf-ctl");
        r2.enviar("SUB;tpf-r-r2");
        r2.enviar("SUB;tpf-ctl");
        Thread.sleep(200);

        assertEquals(1, hub.publish("tpf-r-r1", "STORE;so-para-r1"));
        assertEquals("STORE;so-para-r1", r1.receber());
        assertNull(r2.recebidas.poll(300, TimeUnit.MILLISECONDS));

        assertEquals(2, hub.publish("tpf-ctl", "DIFUSAO"));
        assertEquals("DIFUSAO", r1.receber());
        assertEquals("DIFUSAO", r2.receber());

        // r2 escreve "r1" dentro da mensagem, mas o líder recebe o id da LIGAÇÃO
        r2.enviar("PUB;tpf-lider;ACK;r1;abc;abc");
        assertEquals("r2|ACK;r1;abc;abc", noLider.poll(3, TimeUnit.SECONDS));
    }

    @Test
    void revogarRemoveDeReplicasTxtEDesliga() throws Exception {
        KeyPair par = Ed25519.gerarPar();
        Cliente c = registar("r1", par, hub.gerarToken());
        assertTrue(hub.revogar("r1"));
        assertTrue(c.fechado());
        assertEquals("", replicasTxt());
        Cliente d = ligar();
        d.enviar("OLA;r1");
        recusado(d);
    }
}

package tpf;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;

import org.java_websocket.WebSocket;
import org.java_websocket.exceptions.WebsocketNotConnectedException;
import org.java_websocket.framing.CloseFrame;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Hub pub/sub sobre WebSocket, no mesmo processo do líder.
 *
 * <pre>
 *   1.º registo:   OLA;&lt;id&gt;;&lt;chavePublicaB64&gt;;&lt;token&gt;
 *   seguintes:     OLA;&lt;id&gt;
 *   hub:           DESAFIO;&lt;nonceB64&gt;
 *   réplica:       PROVA;&lt;id&gt;;&lt;assinaturaB64&gt;     assina "tpf-registo|" + id + "|" + nonceB64
 *   hub:           OK;&lt;id&gt;                          (autenticada)
 *   réplica:       SUB;&lt;topico&gt;                     só tpf-r-&lt;o seu id&gt; e tpf-ctl
 *   réplica:       PUB;&lt;topico&gt;;&lt;mensagem&gt;         só tpf-lider (entregue ao líder em processo)
 *   hub:           ERRO;&lt;motivo&gt;                    antes de desligar
 * </pre>
 *
 * Estado por ligação: {@code NOVA → DESAFIADA → AUTENTICADA}. Qualquer mensagem fora de ordem
 * desliga o cliente e regista o evento {@code ERRO}.
 *
 * <p>Threads: a biblioteca Java-WebSocket entrega as mensagens de cada ligação sempre pela mesma
 * thread de trabalho (por isso, dentro de uma ligação, chegam por ordem), mas ligações diferentes
 * correm em paralelo. O estado de cada ligação ({@link Sessao}) é protegido pelo seu próprio
 * monitor, exceto no {@link #onClose} (ver lá porquê); os mapas partilhados são
 * {@code ConcurrentHashMap} e os tokens são protegidos por {@code synchronized (tokens)}.
 */
public class PubSubHub extends WebSocketServer implements Publicador {

    private static final Logger log = LoggerFactory.getLogger(PubSubHub.class);

    /** Ids de réplica: usados em tópicos e nomes de ficheiros, por isso só caracteres seguros. */
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9_-]{1,64}");

    public static final int NONCE_BYTES = 32;
    public static final int TOKEN_BYTES = 16;

    /** O que o líder recebe do hub. Chamado nas threads do WebSocket. */
    public interface Ouvinte {
        /** Uma mensagem {@code PUB;tpf-lider;<mensagem>}, com o id AUTENTICADO da ligação que a enviou. */
        void mensagem(String idAutenticado, String mensagem);

        /** Uma réplica nova acabou de ficar gravada em replicas.txt. */
        default void registada(String id) {}

        default void ligada(String id) {}

        /** Chamado com o lock interno da ligação (ver {@link #onClose}): tem de ser rápido e não esperar por locks. */
        default void desligada(String id) {}
    }

    enum EstadoLigacao { NOVA, DESAFIADA, AUTENTICADA }

    /**
     * Estado de uma ligação (anexado com {@code conn.setAttachment}). Os campos da máquina de estados
     * são protegidos pelo monitor da Sessao. {@code id}, {@code fechada} e {@code topicos} também são
     * lidos pelo {@link #onClose}, que NÃO usa esse monitor (ver o comentário lá), por isso são
     * {@code volatile} ou concorrentes.
     */
    static final class Sessao {
        EstadoLigacao estado = EstadoLigacao.NOVA;
        volatile String id;
        String nonceB64;          // só existe entre o DESAFIO e a PROVA; é descartado após uma tentativa
        PublicKey chave;          // chave com que a PROVA é verificada
        String chaveB64;          // só no 1.º registo: a gravar em replicas.txt depois da PROVA
        String token;             // só no 1.º registo: consumido depois da PROVA
        boolean primeiroRegisto;
        volatile boolean fechada; // recusada ou fechada: não se trata mais nenhuma mensagem
        final Set<String> topicos = ConcurrentHashMap.newKeySet();
    }

    // ------------------------------------------------------------------
    // Estado partilhado
    // ------------------------------------------------------------------

    /** tópico → ligações que o subscreveram. */
    final Map<String, Set<WebSocket>> subscricoes = new ConcurrentHashMap<>();

    /** token → instante em que foi gerado. Um token usado é removido. Protegido por synchronized(tokens). */
    final Map<String, Long> tokens = new HashMap<>();

    /** id autenticado → ligação atual dessa réplica. */
    private final Map<String, WebSocket> autenticadas = new ConcurrentHashMap<>();

    private final ChavesReplicas chaves;
    private final Eventos eventos;
    private final long tokenValidadeMs;
    private final Ouvinte ouvinte;
    private final LongSupplier relogio;
    private final SecureRandom aleatorio = new SecureRandom();

    private final CountDownLatch arrancou = new CountDownLatch(1);
    private volatile Exception erroArranque;

    public PubSubHub(InetSocketAddress endereco, ChavesReplicas chaves, Eventos eventos,
                     long tokenValidadeMs, Ouvinte ouvinte) {
        this(endereco, chaves, eventos, tokenValidadeMs, ouvinte, System::currentTimeMillis);
    }

    PubSubHub(InetSocketAddress endereco, ChavesReplicas chaves, Eventos eventos,
              long tokenValidadeMs, Ouvinte ouvinte, LongSupplier relogio) {
        super(endereco);
        this.chaves = chaves;
        this.eventos = eventos;
        this.tokenValidadeMs = tokenValidadeMs;
        this.ouvinte = ouvinte;
        this.relogio = relogio;
        setReuseAddr(true);
        setConnectionLostTimeout(10);   // ping/pong: deteta ligações TCP mortas em ~10 s
    }

    /** Arranca o servidor e espera que o porto esteja à escuta (ou falhe). */
    public void iniciar() throws IOException, InterruptedException {
        start();
        if (!arrancou.await(10, TimeUnit.SECONDS)) throw new IOException("O hub não arrancou em 10 s");
        if (erroArranque != null) throw new IOException("Hub: " + erroArranque.getMessage(), erroArranque);
    }

    public static boolean idValido(String id) {
        return id != null && ID.matcher(id).matches();
    }

    // ------------------------------------------------------------------
    // Tokens (/replica-token)
    // ------------------------------------------------------------------

    /** Gera um token de uso único, válido durante {@code tokenValidadeMs}. Base64url: sem ';'. */
    public String gerarToken() {
        byte[] b = new byte[TOKEN_BYTES];
        aleatorio.nextBytes(b);
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(b);
        long agora = relogio.getAsLong();
        synchronized (tokens) {
            tokens.values().removeIf(criado -> agora - criado >= tokenValidadeMs);   // limpa os expirados
            tokens.put(token, agora);
        }
        // o valor do token não vai para os eventos: é um segredo até ser usado
        eventos.registar("TOKEN", "gerado validade=" + tokenValidadeMs + "ms");
        return token;
    }

    private boolean tokenValido(String token, long agora) {
        synchronized (tokens) {
            Long criado = tokens.get(token);
            return criado != null && agora - criado < tokenValidadeMs;
        }
    }

    /** Verifica e consome numa só operação: dois registos com o mesmo token não podem ambos ter sucesso. */
    private boolean consumirToken(String token, long agora) {
        synchronized (tokens) {
            if (!tokenValido(token, agora)) return false;
            tokens.remove(token);
            return true;
        }
    }

    // ------------------------------------------------------------------
    // Publicação
    // ------------------------------------------------------------------

    @Override
    public int publish(String topico, String mensagem) {
        Set<WebSocket> subs = subscricoes.get(topico);
        if (subs == null) return 0;
        int n = 0;
        for (WebSocket conn : subs) {
            try {
                if (conn.isOpen()) {
                    conn.send(mensagem);   // thread-safe: põe na fila de saída da ligação
                    n++;
                }
            } catch (WebsocketNotConnectedException e) {
                // fechou entretanto; o onClose retira-a das subscrições
            }
        }
        return n;
    }

    public boolean ligada(String id) {
        WebSocket c = autenticadas.get(id);
        return c != null && c.isOpen();
    }

    /**
     * /replica-remover: revoga a chave (remove de replicas.txt) e desliga a réplica, se estiver ligada.
     *
     * @return false se o id não estava registado
     */
    public boolean revogar(String id) throws IOException {
        boolean existia = chaves.remover(id);
        WebSocket c = autenticadas.get(id);
        if (c != null) c.close(CloseFrame.POLICY_VALIDATION, "réplica removida");
        if (existia) eventos.registar("REPLICA-REMOVIDA", id + (c != null ? " (desligada)" : ""));
        return existia;
    }

    // ------------------------------------------------------------------
    // WebSocketServer
    // ------------------------------------------------------------------

    @Override
    public void onStart() {
        eventos.registar("HUB", "à escuta no porto " + getPort());
        arrancou.countDown();
    }

    @Override
    public void onOpen(WebSocket conn, ClientHandshake handshake) {
        conn.setAttachment(new Sessao());
    }

    @Override
    public void onMessage(WebSocket conn, String mensagem) {
        Sessao s = conn.getAttachment();
        if (s == null) return;
        String evento = null;   // ligada/registada: o ouvinte é chamado fora do monitor da sessão
        String id;
        synchronized (s) {
            if (s.fechada) return;
            try {
                evento = tratar(conn, s, mensagem);
            } catch (WebsocketNotConnectedException e) {
                s.fechada = true;   // o cliente desligou a meio: nada a responder
            } catch (RuntimeException e) {
                recusar(conn, s, "mensagem inválida (" + e.getMessage() + ")");
            }
            id = s.id;
        }
        if ("registada".equals(evento)) chamarOuvinte(() -> ouvinte.registada(id));
        if (evento != null && !s.fechada) chamarOuvinte(() -> ouvinte.ligada(id));
    }

    /** Máquina de estados da ligação. Devolve "registada"/"ligada" quando a PROVA é aceite. */
    private String tratar(WebSocket conn, Sessao s, String mensagem) {
        String tipo = mensagem.contains(";") ? mensagem.substring(0, mensagem.indexOf(';')) : mensagem;
        switch (s.estado) {
            case NOVA -> {
                if (!tipo.equals("OLA")) {
                    recusar(conn, s, tipo + " antes do OLA/PROVA");
                    return null;
                }
                tratarOla(conn, s, mensagem.split(";", -1));
                return null;
            }
            case DESAFIADA -> {
                if (!tipo.equals("PROVA")) {
                    recusar(conn, s, tipo + " antes da PROVA");
                    return null;
                }
                return tratarProva(conn, s, mensagem.split(";", -1));
            }
            case AUTENTICADA -> {
                switch (tipo) {
                    case "SUB" -> tratarSub(conn, s, mensagem.split(";", -1));
                    case "PUB" -> tratarPub(conn, s, mensagem.split(";", 3));
                    default -> recusar(conn, s, tipo + " depois de autenticada");
                }
                return null;
            }
        }
        return null;
    }

    private void tratarOla(WebSocket conn, Sessao s, String[] p) {
        if (p.length != 2 && p.length != 4) {
            recusar(conn, s, "OLA mal formado");
            return;
        }
        String id = p[1];
        if (!idValido(id)) {
            recusar(conn, s, "id inválido");
            return;
        }
        s.id = id;
        String registada = chaves.chave(id);
        try {
            if (p.length == 2) {
                // Religação de uma réplica já registada
                if (registada == null) {
                    recusar(conn, s, "id não registado (o 1.º registo precisa de chave e token)");
                    return;
                }
                s.chave = Ed25519.chavePublicaB64(registada);
            } else if (registada != null) {
                // Id já registado: só aceita se for a MESMA chave (a réplica voltou a mandar o token)
                if (!registada.equals(p[2])) {
                    recusar(conn, s, "id já registado com outra chave");
                    return;
                }
                s.chave = Ed25519.chavePublicaB64(registada);
            } else {
                // 1.º registo: o token tem de existir, não ter sido usado e ter menos de 10 min.
                // Só é consumido depois de uma PROVA válida.
                if (!tokenValido(p[3], relogio.getAsLong())) {
                    recusar(conn, s, "token inválido, já usado ou expirado");
                    return;
                }
                s.chave = Ed25519.chavePublicaB64(p[2]);
                s.chaveB64 = p[2];
                s.token = p[3];
                s.primeiroRegisto = true;
            }
        } catch (GeneralSecurityException e) {
            recusar(conn, s, "chave pública inválida");
            return;
        }
        byte[] nonce = new byte[NONCE_BYTES];
        aleatorio.nextBytes(nonce);   // novo em cada ligação
        s.nonceB64 = Base64.getEncoder().encodeToString(nonce);
        s.estado = EstadoLigacao.DESAFIADA;
        conn.send("DESAFIO;" + s.nonceB64);
    }

    private String tratarProva(WebSocket conn, Sessao s, String[] p) {
        String nonce = s.nonceB64;
        s.nonceB64 = null;   // uma só tentativa por desafio
        if (p.length != 3 || !s.id.equals(p[1])) {
            recusar(conn, s, "PROVA com id diferente do OLA");
            return null;
        }
        if (nonce == null || !verificarProva(s.chave, s.id, nonce, p[2])) {
            recusar(conn, s, "PROVA inválida");
            return null;
        }
        boolean nova = false;
        if (s.primeiroRegisto) {
            // Só agora, com a posse da chave privada provada, o token é consumido e a réplica gravada
            if (!consumirToken(s.token, relogio.getAsLong())) {
                recusar(conn, s, "token já usado ou expirado");
                return null;
            }
            try {
                if (!chaves.adicionar(s.id, s.chaveB64)) {
                    devolverToken(s.token);
                    recusar(conn, s, "id registado entretanto por outra ligação");
                    return null;
                }
            } catch (IOException e) {
                devolverToken(s.token);
                recusar(conn, s, "falha a gravar replicas.txt: " + e.getMessage());
                return null;
            }
            s.token = null;
            nova = true;
            eventos.registar("REPLICA-REGISTADA", s.id);
        }
        s.estado = EstadoLigacao.AUTENTICADA;
        WebSocket antiga = autenticadas.put(s.id, conn);
        if (antiga != null && antiga != conn) {
            antiga.close(CloseFrame.POLICY_VALIDATION, "substituída por uma ligação nova");
        }
        if (s.fechada) {
            // O cliente desligou enquanto a PROVA era tratada e o onClose já correu: desfaz o registo da ligação
            autenticadas.remove(s.id, conn);
            return nova ? "registada" : null;
        }
        conn.send("OK;" + s.id);
        eventos.registar("REPLICA-LIGADA", s.id + " " + endereco(conn));
        return nova ? "registada" : "ligada";
    }

    private void devolverToken(String token) {
        synchronized (tokens) {
            tokens.putIfAbsent(token, relogio.getAsLong());
        }
    }

    /** Verifica a assinatura Ed25519 de {@code "tpf-registo|" + id + "|" + nonceB64}. */
    boolean verificarProva(PublicKey chave, String id, String nonceB64, String assinaturaB64) {
        byte[] assinatura;
        try {
            assinatura = Base64.getDecoder().decode(assinaturaB64);
        } catch (IllegalArgumentException e) {
            return false;
        }
        return Ed25519.verificar(chave, Ed25519.mensagemRegisto(id, nonceB64), assinatura);
    }

    private void tratarSub(WebSocket conn, Sessao s, String[] p) {
        if (p.length != 2) {
            recusar(conn, s, "SUB mal formado");
            return;
        }
        String topico = p[1];
        if (!topico.equals(Wire.topicoReplica(s.id)) && !topico.equals(Wire.TOPICO_CTL)) {
            recusar(conn, s, "SUB não autorizado em " + topico);
            return;
        }
        Set<WebSocket> subs = subscricoes.computeIfAbsent(topico, t -> ConcurrentHashMap.newKeySet());
        subs.add(conn);
        s.topicos.add(topico);
        // O onClose não usa o monitor da Sessao: se correu entretanto e não viu este tópico, retira-se aqui
        if (s.fechada) subs.remove(conn);
    }

    private void tratarPub(WebSocket conn, Sessao s, String[] p) {
        if (p.length != 3) {
            recusar(conn, s, "PUB mal formado");
            return;
        }
        if (!p[1].equals(Wire.TOPICO_LIDER)) {
            recusar(conn, s, "PUB não autorizado em " + p[1]);
            return;
        }
        String id = s.id;
        chamarOuvinte(() -> ouvinte.mensagem(id, p[2]));
    }

    /** Regista ERRO, avisa o cliente e desliga-o. */
    private void recusar(WebSocket conn, Sessao s, String motivo) {
        s.fechada = true;
        s.nonceB64 = null;
        eventos.registar("ERRO", motivo + " id=" + (s.id == null ? "?" : s.id) + " " + endereco(conn));
        try {
            conn.send("ERRO;" + motivo.replace(';', ','));
        } catch (WebsocketNotConnectedException ignorada) {
            // já fechou
        }
        conn.close(CloseFrame.POLICY_VALIDATION, motivo);
    }

    /**
     * ATENÇÃO à ordem dos locks: a Java-WebSocket chama este método dentro de
     * {@code WebSocketImpl.closeConnection}, que é {@code synchronized} na ligação (lock interno da
     * biblioteca), por exemplo na thread de seleção quando o TCP fecha. Ao mesmo tempo, o
     * {@link #onMessage} desta ligação pode estar a chamar {@code conn.close()} (também
     * {@code synchronized} na ligação) com o monitor da Sessao. Se este método usasse o monitor da
     * Sessao havia um ciclo (ligação → Sessao vs Sessao → ligação) e um deadlock que parava o hub.
     * Por isso aqui só se usam campos {@code volatile} e estruturas concorrentes.
     */
    @Override
    public void onClose(WebSocket conn, int code, String reason, boolean remote) {
        Sessao s = conn.getAttachment();
        if (s == null) return;
        s.fechada = true;   // escrito antes de ler os tópicos: ver tratarSub
        String id = s.id;
        for (String t : s.topicos) {
            Set<WebSocket> subs = subscricoes.get(t);
            if (subs != null) subs.remove(conn);
        }
        // Só conta como "desligada" se esta era a ligação atual da réplica
        if (id != null && autenticadas.remove(id, conn)) {
            eventos.registar("REPLICA-DESLIGADA", id + " código=" + code);
            chamarOuvinte(() -> ouvinte.desligada(id));
        }
    }

    @Override
    public void onError(WebSocket conn, Exception ex) {
        if (conn == null) {
            // Erro do servidor (ex.: porto ocupado)
            log.error("Erro no hub", ex);
            if (arrancou.getCount() > 0) {
                erroArranque = ex;
                arrancou.countDown();
            }
        } else {
            log.warn("Erro na ligação {}: {}", endereco(conn), ex.toString());
        }
    }

    private void chamarOuvinte(Runnable r) {
        try {
            r.run();
        } catch (RuntimeException e) {
            log.error("Erro no tratamento de uma mensagem do hub", e);
        }
    }

    private static String endereco(WebSocket conn) {
        try {
            return String.valueOf(conn.getRemoteSocketAddress());
        } catch (RuntimeException e) {
            return "?";
        }
    }
}

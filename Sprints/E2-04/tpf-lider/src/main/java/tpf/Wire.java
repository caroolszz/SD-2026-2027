package tpf;

/**
 * Parâmetros do sistema e nomes de ficheiros partilhados pelo líder.
 *
 * Os valores numéricos podem ser alterados no arranque com propriedades de sistema
 * {@code -Dtpf.*}, por exemplo:
 * <pre>
 *   mvn compile exec:java -Dtpf.selagemMs=2000 -Dtpf.r=3 -Dtpf.porto=8765
 * </pre>
 */
public final class Wire {

    private Wire() {}

    // ------------------------------------------------------------------
    // Sprint E2-02: registo durável, chunks e cifra
    // ------------------------------------------------------------------

    /** Tamanho (sem padding) a partir do qual o chunk aberto é selado. {@code -Dtpf.chunkMaxBytes} */
    public static final int CHUNK_MAX_BYTES = Integer.getInteger("tpf.chunkMaxBytes", 65536);

    /** O chunk serializado é completado com padding até um múltiplo deste valor. {@code -Dtpf.padBytes} */
    public static final int PAD_BYTES = Integer.getInteger("tpf.padBytes", 4096);

    /** Tempo máximo, desde o primeiro registo, até o chunk aberto ser selado. {@code -Dtpf.selagemMs} */
    public static final long SELAGEM_MS = Long.getLong("tpf.selagemMs", 5000L);

    /** Pasta do líder (master.key, registos.log, eventos-lider.txt, selados/, ...). {@code -Dtpf.dir} */
    public static final String PASTA = System.getProperty("tpf.dir", ".");

    /** Tamanho do texto de cada registo sintético de /rajada. {@code -Dtpf.rajadaBytes} */
    public static final int RAJADA_TEXTO_BYTES = Integer.getInteger("tpf.rajadaBytes", 512);

    // ------------------------------------------------------------------
    // Sprint E2-03: hub pub/sub, réplicas, colocação e escrita replicada
    // ------------------------------------------------------------------

    /** Porto TCP do hub WebSocket ({@code PubSubHub}). {@code -Dtpf.porto} */
    public static final int PORTO = Integer.getInteger("tpf.porto", 8765);

    /** Período dos heartbeats das réplicas. {@code -Dtpf.periodoHbMs} */
    public static final long PERIODO_HB_MS = Long.getLong("tpf.periodoHbMs", 2000L);

    /** Sem heartbeat há pelo menos isto → SUSPEITA (3 heartbeats em falta). {@code -Dtpf.suspeitaMs} */
    public static final long SUSPEITA_MS = Long.getLong("tpf.suspeitaMs", 6000L);

    /** Sem heartbeat há pelo menos isto → MORTA (5 heartbeats em falta). {@code -Dtpf.mortaMs} */
    public static final long MORTA_MS = Long.getLong("tpf.mortaMs", 10000L);

    /** Validade de um token de /replica-token (10 min). {@code -Dtpf.tokenValidadeMs} */
    public static final long TOKEN_VALIDADE_MS = Long.getLong("tpf.tokenValidadeMs", 600_000L);

    /** Número de cópias pretendido para cada chunk. {@code -Dtpf.r} */
    public static final int R = Integer.getInteger("tpf.r", 3);

    /** Mínimo absoluto de ACK válidos para um chunk ser DURAVEL. {@code -Dtpf.wMin} */
    public static final int W_MIN = Integer.getInteger("tpf.wMin", 2);

    /** Tempo de espera pelos ACK de uma ronda de STORE. {@code -Dtpf.ackTimeoutMs} */
    public static final long ACK_TIMEOUT_MS = Long.getLong("tpf.ackTimeoutMs", 4000L);

    /** Número máximo de rondas de STORE por chunk. {@code -Dtpf.maxRondas} */
    public static final int MAX_RONDAS = Integer.getInteger("tpf.maxRondas", 3);

    /** Folga exigida no espaço livre de uma réplica, além do tamanho do chunk. {@code -Dtpf.margemBytes} */
    public static final long MARGEM_BYTES = Long.getLong("tpf.margemBytes", 65536L);

    /** Expoente do espaço livre na pontuação da colocação. {@code -Dtpf.alfa} */
    public static final double ALFA = Double.parseDouble(System.getProperty("tpf.alfa", "1.0"));

    /** Backoff de religação das réplicas: mínimo. {@code -Dtpf.backoffMinMs} */
    public static final long BACKOFF_MIN_MS = Long.getLong("tpf.backoffMinMs", 1000L);

    /** Backoff de religação das réplicas: máximo. {@code -Dtpf.backoffMaxMs} */
    public static final long BACKOFF_MAX_MS = Long.getLong("tpf.backoffMaxMs", 30000L);

    /** Maioria de r réplicas: ⌊r/2⌋+1. Não é uma constante: deriva de R. */
    public static int maioria(int r) {
        return r / 2 + 1;
    }

    /** ACK válidos necessários para DURAVEL: max(W_MIN, ⌊r/2⌋+1). 2 com r = 3, 3 com r = 5. */
    public static int acksNecessarios(int r, int wMin) {
        return Math.max(wMin, maioria(r));
    }

    // ------------------------------------------------------------------
    // Tópicos do hub
    // ------------------------------------------------------------------

    /** Prefixo do tópico dirigido a uma réplica: {@code tpf-r-<id>}. */
    public static final String PREFIXO_TOPICO_REPLICA = "tpf-r-";

    /** Difusão do líder para todas as réplicas (E2-04: MANIFESTO? e INVENTARIO? da recuperação total). */
    public static final String TOPICO_CTL = "tpf-ctl";

    /** Tópico das réplicas para o líder (HB, INVENTARIO, ACK). Entregue em processo. */
    public static final String TOPICO_LIDER = "tpf-lider";

    public static String topicoReplica(String id) {
        return PREFIXO_TOPICO_REPLICA + id;
    }

    // ------------------------------------------------------------------
    // Sprint E2-04: manutenção da replicação, manifesto e recuperação
    // ------------------------------------------------------------------

    /** Período de cada ronda do reconciliador. {@code -Dtpf.reconciliacao} */
    public static final long RECONCILIACAO_MS = Long.getLong("tpf.reconciliacao", 5000L);

    /**
     * O manifesto é publicado sempre que o catálogo muda (na ronda seguinte) e, mesmo sem
     * mudanças, a cada MANIFESTO_MS: 30 s = 6 rondas. Ver a justificação no README. {@code -Dtpf.manifesto}
     */
    public static final long MANIFESTO_MS = Long.getLong("tpf.manifesto", 30000L);

    /** Tempo de recolha das respostas a MANIFESTO? na recuperação total. {@code -Dtpf.esperaManifesto} */
    public static final long ESPERA_MANIFESTO_MS = Long.getLong("tpf.esperaManifesto", 10000L);

    /** Máximo de chunks reparados por ronda do reconciliador. {@code -Dtpf.reparacoes} */
    public static final int REPARACOES_POR_RONDA = Integer.getInteger("tpf.reparacoes", 20);

    /** Desafios de posse pré-calculados por chunk, na selagem. */
    public static final int DESAFIOS_POR_CHUNK = 8;

    /** Bytes lidos por cada desafio de posse. */
    public static final int DESAFIO_BYTES = 1024;

    // ------------------------------------------------------------------
    // Mensagens novas (E2-04): texto, campos separados por ';', bytes em Base64.
    // Cada uma tem encode() e decode(String). <pedido> é gerado pelo líder e serve para
    // associar a resposta ao pedido (e descartar respostas atrasadas).
    // ------------------------------------------------------------------

    private static String[] campos(String m, String tipo, int n) {
        String[] p = m.split(";", -1);
        if (p.length != n || !p[0].equals(tipo)) {
            throw new IllegalArgumentException(tipo + " mal formado (" + p.length + " campos, esperados " + n + ")");
        }
        return p;
    }

    /** {@code FETCH;<pedido>;<chunkId>} líder → tpf-r-&lt;id&gt;. */
    public record Fetch(String pedido, String chunkId) {
        public String encode() { return "FETCH;" + pedido + ";" + chunkId; }
        public static Fetch decode(String m) { String[] p = campos(m, "FETCH", 3); return new Fetch(p[1], p[2]); }
    }

    /** {@code DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>} réplica → tpf-lider. */
    public record Data(String replica, String pedido, String chunkId, int versaoChave, String salt, String nonce,
                       String dados) {
        public String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";" + versaoChave + ";" + salt + ";" + nonce + ";" + dados;
        }
        public static Data decode(String m) {
            String[] p = campos(m, "DATA", 8);
            return new Data(p[1], p[2], p[3], Integer.parseInt(p[4]), p[5], p[6], p[7]);
        }
        /** O chunk tal como a réplica o devolveu (sem verificar nada). */
        public Sealed paraSealed() {
            java.util.Base64.Decoder b = java.util.Base64.getDecoder();
            return new Sealed(chunkId, versaoChave, b.decode(salt), b.decode(nonce), b.decode(dados));
        }
    }

    /** {@code DELETE;<chunkId>} líder → tpf-r-&lt;id&gt;. */
    public record Delete(String chunkId) {
        public String encode() { return "DELETE;" + chunkId; }
        public static Delete decode(String m) { return new Delete(campos(m, "DELETE", 2)[1]); }
    }

    /** {@code MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>} líder → tpf-r-&lt;id&gt; | réplica → tpf-lider. */
    public record Manifesto(long versao, String chunkId, int versaoChave, String salt, String nonce, String dados) {
        public String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";" + salt + ";" + nonce + ";" + dados;
        }
        public static Manifesto decode(String m) {
            String[] p = campos(m, "MANIFESTO", 7);
            return new Manifesto(Long.parseLong(p[1]), p[2], Integer.parseInt(p[3]), p[4], p[5], p[6]);
        }
        public static Manifesto de(long versao, Sealed s) {
            java.util.Base64.Encoder b = java.util.Base64.getEncoder();
            return new Manifesto(versao, s.id(), s.keyVersion(), b.encodeToString(s.salt()), b.encodeToString(s.nonce()),
                    b.encodeToString(s.ciphertext()));
        }
        public Sealed paraSealed() {
            java.util.Base64.Decoder b = java.util.Base64.getDecoder();
            return new Sealed(chunkId, versaoChave, b.decode(salt), b.decode(nonce), b.decode(dados));
        }
    }

    /** {@code MANIFESTO?;<pedido>} líder → tpf-ctl. */
    public record PedidoManifesto(String pedido) {
        public String encode() { return "MANIFESTO?;" + pedido; }
        public static PedidoManifesto decode(String m) { return new PedidoManifesto(campos(m, "MANIFESTO?", 2)[1]); }
    }

    /** {@code INVENTARIO?;<pedido>} líder → tpf-r-&lt;id&gt; | tpf-ctl. */
    public record PedidoInventario(String pedido) {
        public String encode() { return "INVENTARIO?;" + pedido; }
        public static PedidoInventario decode(String m) { return new PedidoInventario(campos(m, "INVENTARIO?", 2)[1]); }
    }

    /** {@code INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...} réplica → tpf-lider. */
    public record Inventario(String replica, String pedido, java.util.List<String> chunkIds) {
        public String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";" + chunkIds.size() + ";" + String.join(",", chunkIds);
        }
        public static Inventario decode(String m) {
            String[] p = campos(m, "INVENTARIO", 5);
            java.util.List<String> ids = p[4].isEmpty() ? java.util.List.of() : java.util.List.of(p[4].split(","));
            if (ids.size() != Integer.parseInt(p[3])) throw new IllegalArgumentException("INVENTARIO: n não bate com a lista");
            return new Inventario(p[1], p[2], ids);
        }
    }

    /** {@code POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>} líder → tpf-r-&lt;id&gt;. */
    public record PedidoPosse(String pedido, String chunkId, int inicio, int comprimento, String nonce) {
        public String encode() { return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";" + nonce; }
        public static PedidoPosse decode(String m) {
            String[] p = campos(m, "POSSE?", 6);
            return new PedidoPosse(p[1], p[2], Integer.parseInt(p[3]), Integer.parseInt(p[4]), p[5]);
        }
    }

    /** {@code POSSE;<replica>;<pedido>;<sha256(nonce || bytes)>} réplica → tpf-lider. */
    public record Posse(String replica, String pedido, String hash) {
        public String encode() { return "POSSE;" + replica + ";" + pedido + ";" + hash; }
        public static Posse decode(String m) { String[] p = campos(m, "POSSE", 4); return new Posse(p[1], p[2], p[3]); }
    }

    // ------------------------------------------------------------------
    // Ficheiros dentro da pasta do líder
    // ------------------------------------------------------------------

    public static final String FICHEIRO_MASTER_KEY = "master.key";
    public static final String FICHEIRO_REGISTOS = "registos.log";
    public static final String FICHEIRO_EVENTOS = "eventos-lider.txt";
    public static final String PASTA_SELADOS = "selados";
    public static final String FICHEIRO_REPLICAS = "replicas.txt";
    public static final String FICHEIRO_CATALOGO = "catalogo.txt";
    public static final String FICHEIRO_DESAFIOS = "desafios.txt";
    public static final String FICHEIRO_VERSAO_MANIFESTO = "manifesto.versao";
}

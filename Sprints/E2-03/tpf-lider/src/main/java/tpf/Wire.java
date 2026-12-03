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

    /** Difusão do líder para todas as réplicas (usado a partir do próximo sprint). */
    public static final String TOPICO_CTL = "tpf-ctl";

    /** Tópico das réplicas para o líder (HB, INVENTARIO, ACK). Entregue em processo. */
    public static final String TOPICO_LIDER = "tpf-lider";

    public static String topicoReplica(String id) {
        return PREFIXO_TOPICO_REPLICA + id;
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
}

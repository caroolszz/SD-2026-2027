package tpf;

/**
 * Parâmetros da réplica (os mesmos nomes e valores do {@code Wire} do líder).
 * Alteráveis no arranque com {@code -Dtpf.*}.
 */
public final class Wire {

    private Wire() {}

    /** Período dos heartbeats. {@code -Dtpf.periodoHbMs} */
    public static final long PERIODO_HB_MS = Long.getLong("tpf.periodoHbMs", 2000L);

    /** Backoff exponencial de religação: começa aqui... {@code -Dtpf.backoffMinMs} */
    public static final long BACKOFF_MIN_MS = Long.getLong("tpf.backoffMinMs", 1000L);

    /** ...e duplica até aqui. {@code -Dtpf.backoffMaxMs} */
    public static final long BACKOFF_MAX_MS = Long.getLong("tpf.backoffMaxMs", 30000L);

    /** Pasta onde ficam {@code dados-<id>/} e {@code eventos-<id>.txt}. {@code -Dtpf.dir} */
    public static final String PASTA = System.getProperty("tpf.dir", ".");

    /**
     * Falha introduzida de propósito, só para as experiências. {@code -Dtpf.falha=...}
     * <ul>
     *   <li>{@code hash-errado}: grava o chunk mas responde ao STORE com um hash errado (exp. 8)</li>
     *   <li>{@code id-falso:<outroId>}: envia o ACK com o id de outra réplica (exp. 9)</li>
     *   <li>{@code prova-outra-chave}: assina a PROVA com uma chave nova, que o hub não conhece (exp. 1)</li>
     * </ul>
     */
    public static final String FALHA = System.getProperty("tpf.falha", "");

    /** E2-04: o manifesto guardado (a mensagem MANIFESTO completa, tal como veio do líder). */
    public static final String FICHEIRO_MANIFESTO = "manifesto.bin";

    public static final String PREFIXO_TOPICO_REPLICA = "tpf-r-";
    public static final String TOPICO_CTL = "tpf-ctl";
    public static final String TOPICO_LIDER = "tpf-lider";

    public static String topicoReplica(String id) {
        return PREFIXO_TOPICO_REPLICA + id;
    }
}

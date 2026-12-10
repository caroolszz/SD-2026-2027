package tpf;

/**
 * Detetor de falhas de UMA réplica, por tempo desde o último heartbeat:
 *
 * <pre>
 *   agora − último &lt; SUSPEITA_MS            → VIVA
 *   SUSPEITA_MS ≤ agora − último &lt; MORTA_MS → SUSPEITA   (3 heartbeats em falta)
 *   agora − último ≥ MORTA_MS               → MORTA      (5 heartbeats em falta)
 * </pre>
 *
 * Não é thread-safe: é usado só dentro do {@link ReplicaRegistry}, que o protege.
 */
final class HeartbeatMonitor {

    enum Estado { VIVA, SUSPEITA, MORTA }

    private final long suspeitaMs;
    private final long mortaMs;
    private long ultimoHb;
    private Estado estado = Estado.VIVA;
    /**
     * E2-04: atraso médio dos heartbeats face ao período (média exponencial de |intervalo − período|).
     * É o "tempo de resposta dos últimos heartbeats" usado para ordenar as réplicas no pedirChunk:
     * uma réplica cujos HB chegam a horas está menos carregada ou mais perto.
     */
    private double atrasoMs;
    private static final double PESO = 0.3;

    HeartbeatMonitor(long suspeitaMs, long mortaMs, long agora) {
        if (suspeitaMs <= 0 || mortaMs <= suspeitaMs) {
            throw new IllegalArgumentException("É preciso 0 < SUSPEITA_MS < MORTA_MS");
        }
        this.suspeitaMs = suspeitaMs;
        this.mortaMs = mortaMs;
        this.ultimoHb = agora;
    }

    /** Heartbeat recebido: a réplica passa (ou volta) a VIVA. Devolve o estado anterior. */
    Estado heartbeat(long agora) {
        Estado antigo = estado;
        long intervalo = agora - ultimoHb;
        if (antigo != Estado.MORTA) {   // depois de uma falha o intervalo não diz nada sobre a rede
            atrasoMs = (1 - PESO) * atrasoMs + PESO * Math.abs(intervalo - Wire.PERIODO_HB_MS);
        }
        ultimoHb = agora;
        estado = Estado.VIVA;
        return antigo;
    }

    /** Recalcula o estado pelo tempo passado. Devolve o estado anterior. */
    Estado atualizar(long agora) {
        Estado antigo = estado;
        long passou = agora - ultimoHb;
        if (passou >= mortaMs) estado = Estado.MORTA;
        else if (passou >= suspeitaMs) estado = Estado.SUSPEITA;
        else estado = Estado.VIVA;
        return antigo;
    }

    Estado estado() { return estado; }

    long ultimoHb() { return ultimoHb; }

    double atrasoMs() { return atrasoMs; }
}

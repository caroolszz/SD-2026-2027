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
}

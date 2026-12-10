package tpf;

/**
 * Falhas injetadas de propósito para as experiências do E2-04 (secção "Falhas injetadas" da ficha).
 * Todas desligadas por omissão; cada uma liga-se com uma propriedade {@code -Dtpf.falha.*=true}.
 * A falha 3 (ACK antes de gravar) está na réplica: {@code -Dtpf.falha=ack-antes}.
 */
final class Falhas {

    private Falhas() {}

    /** Falha 1: reserveAndChoose escolhe sem reservar espaço. */
    static final boolean SEM_RESERVA = Boolean.getBoolean("tpf.falha.semReserva");

    /** Falha 2: chunkId calculado sobre o texto em claro (e não sobre o texto cifrado). */
    static final boolean ID_EM_CLARO = Boolean.getBoolean("tpf.falha.idEmClaro");

    /** Falha 4: o reconciliador conta só as cópias em réplicas VIVA (ignora as SUSPEITA). */
    static final boolean SO_VIVAS = Boolean.getBoolean("tpf.falha.soVivas");

    /** Falha 5: recuperarTudo aceita o primeiro manifesto que autentica, e não o de versão mais alta. */
    static final boolean PRIMEIRO_MANIFESTO = Boolean.getBoolean("tpf.falha.primeiroManifesto");

    /** Falha 6: nonce fixo a zero em todos os chunks (e manifestos). */
    static final boolean NONCE_ZERO = Boolean.getBoolean("tpf.falha.nonceZero");

    static String ativas() {
        StringBuilder sb = new StringBuilder();
        if (SEM_RESERVA) sb.append(" semReserva");
        if (ID_EM_CLARO) sb.append(" idEmClaro");
        if (SO_VIVAS) sb.append(" soVivas");
        if (PRIMEIRO_MANIFESTO) sb.append(" primeiroManifesto");
        if (NONCE_ZERO) sb.append(" nonceZero");
        return sb.toString().strip();
    }
}

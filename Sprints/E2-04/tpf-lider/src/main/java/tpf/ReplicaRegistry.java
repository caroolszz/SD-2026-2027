package tpf;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * O que o líder sabe de cada réplica: estado (VIVA, SUSPEITA, MORTA), quota e {@code usados}
 * do último HB, {@code reservados} (STORE enviados e ainda sem ACK) e instante do último HB.
 *
 * <pre>
 *   espaço livre efetivo = quota − usados − reservados
 * </pre>
 *
 * <p><b>Concorrência.</b> É usado pelas threads do WebSocket (HB, ACK), pela thread de selagem
 * (escolha das réplicas de um chunk novo), pela thread "replicacao" (timeouts) e pela thread
 * "heartbeat" (atualizar estados), além das threads da JDA (/estado). Todos os métodos são
 * {@code synchronized} no próprio registo. Em particular {@link #reserveAndChoose} lê o espaço
 * livre, escolhe e reserva numa só secção crítica: duas escolhas concorrentes nunca veem o mesmo
 * espaço livre.
 */
public final class ReplicaRegistry {

    /** Fotografia de uma réplica (para /estado e testes). */
    public record InfoReplica(String id, HeartbeatMonitor.Estado estado, long quota, long usados,
                              long reservados, long ultimoHb, double atrasoHbMs) {
        public long livre() { return quota - usados - reservados; }
    }

    private static final class Replica {
        final String id;
        final HeartbeatMonitor monitor;
        long quota;
        long usados;
        long reservados;

        Replica(String id, HeartbeatMonitor monitor) {
            this.id = id;
            this.monitor = monitor;
        }

        long livre() { return quota - usados - reservados; }
    }

    private final Map<String, Replica> replicas = new TreeMap<>();
    /** Réplicas revogadas com /replica-remover: os HB que ainda cheguem são ignorados. */
    private final Set<String> removidas = new HashSet<>();
    private final long suspeitaMs;
    private final long mortaMs;
    private final Eventos eventos;

    public ReplicaRegistry(long suspeitaMs, long mortaMs, Eventos eventos) {
        this.suspeitaMs = suspeitaMs;
        this.mortaMs = mortaMs;
        this.eventos = eventos;
    }

    // ------------------------------------------------------------------
    // Heartbeats e estados
    // ------------------------------------------------------------------

    /** {@code HB;<id>;<usados>;<quota>}: atualiza os dados e passa a réplica a VIVA. */
    public synchronized void onHeartbeat(String id, long usados, long quota, long agora) {
        if (removidas.contains(id)) return;
        Replica r = replicas.get(id);
        if (r == null) {
            r = new Replica(id, new HeartbeatMonitor(suspeitaMs, mortaMs, agora));
            replicas.put(id, r);
            eventos.registar("ESTADO", id + " NOVA -> VIVA");
        } else {
            HeartbeatMonitor.Estado antigo = r.monitor.heartbeat(agora);
            transicao(id, antigo, HeartbeatMonitor.Estado.VIVA);
        }
        r.quota = quota;
        r.usados = usados;
    }

    /** Aplica SUSPEITA_MS e MORTA_MS a todas as réplicas (chamado periodicamente). */
    public synchronized void atualizarEstados(long agora) {
        for (Replica r : replicas.values()) {
            HeartbeatMonitor.Estado antigo = r.monitor.atualizar(agora);
            transicao(r.id, antigo, r.monitor.estado());
        }
    }

    private void transicao(String id, HeartbeatMonitor.Estado antigo, HeartbeatMonitor.Estado novo) {
        if (antigo != novo) eventos.registar("ESTADO", id + " " + antigo + " -> " + novo);
    }

    // ------------------------------------------------------------------
    // Escolha e reservas
    // ------------------------------------------------------------------

    /**
     * Escolhe até {@code count} réplicas para o chunk e reserva {@code tamanho} em cada uma, tudo
     * dentro desta secção sincronizada. Os candidatos são as réplicas que não estão MORTA.
     */
    public synchronized List<String> reserveAndChoose(String chunkId, long tamanho, int count, Set<String> exclude) {
        List<Placement.Candidato> candidatos = new ArrayList<>();
        for (Replica r : replicas.values()) {
            if (r.monitor.estado() != HeartbeatMonitor.Estado.MORTA) {
                candidatos.add(new Placement.Candidato(r.id, r.livre()));
            }
        }
        List<String> escolhidas = Placement.choose(chunkId, tamanho, count, candidatos, exclude);
        if (!Falhas.SEM_RESERVA) {   // E2-04, falha 1: escolhe sem reservar
            for (String id : escolhidas) replicas.get(id).reservados += tamanho;
        }
        return escolhidas;
    }

    /**
     * ACK válido: passa {@code tamanho} de reservados para usados, para o espaço livre não ficar
     * sobrestimado até ao HB seguinte (que traz o valor real).
     */
    public synchronized void confirmarReserva(String id, long tamanho) {
        Replica r = replicas.get(id);
        if (r == null) return;
        r.reservados = Math.max(0, r.reservados - tamanho);
        r.usados += tamanho;
    }

    /** ACK que chegou depois de a reserva já ter sido libertada: só conta nos usados. */
    public synchronized void contabilizar(String id, long tamanho) {
        Replica r = replicas.get(id);
        if (r != null) r.usados += tamanho;
    }

    /** E2-04: DELETE enviado: o espaço deixa de estar usado (o HB seguinte traz o valor real). */
    public synchronized void descontar(String id, long tamanho) {
        Replica r = replicas.get(id);
        if (r != null) r.usados = Math.max(0, r.usados - tamanho);
    }

    /** ACK_TIMEOUT_MS expirou (ou ACK rejeitado): retira {@code tamanho} das reservas. */
    public synchronized void libertar(String id, long tamanho) {
        Replica r = replicas.get(id);
        if (r == null) return;
        r.reservados = Math.max(0, r.reservados - tamanho);
    }

    // ------------------------------------------------------------------
    // /replica-remover e registo de novo
    // ------------------------------------------------------------------

    /** Exclui a réplica da colocação. Devolve false se o líder não a conhecia. */
    public synchronized boolean remover(String id) {
        removidas.add(id);
        boolean existia = replicas.remove(id) != null;
        if (existia) eventos.registar("ESTADO", id + " -> REMOVIDA");
        return existia;
    }

    /** Uma réplica com este id voltou a registar-se com um token novo. */
    public synchronized void readmitir(String id) {
        removidas.remove(id);
    }

    // ------------------------------------------------------------------
    // Consultas
    // ------------------------------------------------------------------

    public synchronized List<InfoReplica> listar() {
        List<InfoReplica> l = new ArrayList<>();
        for (Replica r : replicas.values()) {
            l.add(new InfoReplica(r.id, r.monitor.estado(), r.quota, r.usados, r.reservados, r.monitor.ultimoHb(),
                r.monitor.atrasoMs()));
        }
        return l;
    }

    public synchronized InfoReplica info(String id) {
        Replica r = replicas.get(id);
        return r == null ? null
                : new InfoReplica(r.id, r.monitor.estado(), r.quota, r.usados, r.reservados, r.monitor.ultimoHb(),
                r.monitor.atrasoMs());
    }
}

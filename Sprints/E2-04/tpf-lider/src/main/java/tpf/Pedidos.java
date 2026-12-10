package tpf;

import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Pedidos do líder às réplicas e as suas respostas (E2-04): FETCH → DATA, INVENTARIO? → INVENTARIO.
 *
 * <p>Cada pedido tem um identificador novo ({@code <pedido>} nas mensagens). Quem pede abre o
 * pedido, envia a mensagem e espera na fila; a thread do hub que recebe a resposta entrega-a na
 * fila desse pedido. Uma resposta a um pedido que já não está aberto (atrasada ou repetida) é
 * descartada. Quem espera não segura nenhum lock: as filas são concorrentes.
 */
final class Pedidos {

    /** Uma resposta: quem a enviou (id AUTENTICADO da ligação) e a mensagem já descodificada. */
    record Resposta(String replica, Object mensagem) {}

    private final AtomicLong contador = new AtomicLong();
    private final Map<String, BlockingQueue<Resposta>> abertos = new ConcurrentHashMap<>();
    private final String prefixo = Long.toString(System.currentTimeMillis() % 100000, 36);

    /** Abre um pedido e devolve o seu identificador. */
    String abrir() {
        String id = "p" + prefixo + "-" + contador.incrementAndGet();
        abertos.put(id, new LinkedBlockingQueue<>());
        return id;
    }

    /** Thread do hub: entrega uma resposta. Devolve false se o pedido já não estiver aberto (descartada). */
    boolean entregar(String pedido, String replica, Object mensagem) {
        BlockingQueue<Resposta> q = abertos.get(pedido);
        if (q == null) return false;
        q.offer(new Resposta(replica, mensagem));
        return true;
    }

    /** Espera pela próxima resposta até {@code ms}; null se não chegar a tempo. */
    Resposta esperar(String pedido, long ms) throws InterruptedException {
        BlockingQueue<Resposta> q = abertos.get(pedido);
        return q == null ? null : q.poll(ms, TimeUnit.MILLISECONDS);
    }

    /** Fecha o pedido: respostas que cheguem depois são descartadas. */
    void fechar(String pedido) {
        abertos.remove(pedido);
    }
}

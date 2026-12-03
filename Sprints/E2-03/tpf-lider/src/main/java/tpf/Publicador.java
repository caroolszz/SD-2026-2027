package tpf;

/** Quem entrega mensagens às réplicas. Implementado por {@link PubSubHub}; nos testes, por um falso. */
public interface Publicador {

    /**
     * Envia {@code mensagem} a todas as ligações que subscreveram {@code topico}.
     *
     * @return número de ligações a que a mensagem foi entregue ao socket
     */
    int publish(String topico, String mensagem);
}

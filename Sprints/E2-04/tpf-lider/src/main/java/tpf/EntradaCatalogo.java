package tpf;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Uma linha de {@code catalogo.txt}: {@code chunkId;lsnDe;lsnAte;tamanho;replicas;estado}.
 *
 * @param chunkId  SHA-256 do {@code .bin}
 * @param lsnDe    primeiro LSN do chunk
 * @param lsnAte   último LSN do chunk
 * @param tamanho  bytes do {@code .bin} (o que ocupa em cada réplica)
 * @param replicas réplicas com cópia CONFIRMADA (ACK válido), por ordem de confirmação
 * @param estado   SELADO (ainda não cumpre a durabilidade) ou DURAVEL (cumpre-a)
 *
 * <p>É imutável: o {@link Catalog} substitui a entrada a cada alteração.
 */
public record EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho,
                              List<String> replicas, Estado estado) {

    public enum Estado { SELADO, DURAVEL }

    public EntradaCatalogo {
        replicas = List.copyOf(replicas);
    }

    public static EntradaCatalogo nova(String chunkId, long lsnDe, long lsnAte, long tamanho) {
        return new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, List.of(), Estado.SELADO);
    }

    public int copias() {
        return replicas.size();
    }

    /** Subreplicado = menos de r cópias. É derivado, não é um estado: pode estar DURAVEL e subreplicado. */
    public boolean subreplicado(int r) {
        return replicas.size() < r;
    }

    EntradaCatalogo comReplica(String replica, Estado novoEstado) {
        List<String> l = new ArrayList<>(replicas);
        l.add(replica);
        return new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, l, novoEstado);
    }

    /** E2-04: a mesma entrada sem uma réplica (o estado mantém-se). */
    EntradaCatalogo semReplica(String replica) {
        List<String> l = new ArrayList<>(replicas);
        l.remove(replica);
        return new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, l, estado);
    }

    public String paraLinha() {
        return chunkId + ";" + lsnDe + ";" + lsnAte + ";" + tamanho + ";" + String.join(",", replicas) + ";" + estado;
    }

    public static EntradaCatalogo deLinha(String linha) {
        String[] p = linha.strip().split(";", -1);
        if (p.length != 6) throw new IllegalArgumentException("linha do catálogo com " + p.length + " campos: " + linha);
        List<String> reps = p[4].isEmpty() ? List.of() : Arrays.asList(p[4].split(","));
        return new EntradaCatalogo(p[0], Long.parseLong(p[1]), Long.parseLong(p[2]), Long.parseLong(p[3]),
                reps, Estado.valueOf(p[5]));
    }
}

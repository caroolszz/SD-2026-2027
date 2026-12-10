package tpf;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

/**
 * Colocação por rendezvous hashing ponderado pelo espaço livre.
 *
 * <pre>
 *   u         = (v + 0.5) / 2^53,   v = primeiros 53 bits de SHA-256(chunkId + "|" + replicaId)   ∈ ]0,1[
 *   pontuação = livre^ALFA / -ln(u)
 * </pre>
 *
 * Com ALFA = 1, cada réplica é a primeira escolha com probabilidade proporcional ao seu espaço
 * livre: {@code -ln(u)/w} é uma exponencial de taxa {@code w}, e o mínimo de exponenciais
 * independentes é a de índice i com probabilidade {@code w_i / Σw}. Maximizar {@code w/-ln(u)} é
 * o mesmo que minimizar {@code -ln(u)/w}.
 *
 * <p>Não tem estado: a mesma entrada (chunk, candidatos e espaço livre) dá sempre a mesma escolha.
 */
public final class Placement {

    private Placement() {}

    /** Uma réplica candidata e o seu espaço livre efetivo (quota − usados − reservados). */
    public record Candidato(String id, long livre) {}

    /** {@link #choose(String, long, int, Collection, Set, long, double)} com MARGEM_BYTES e ALFA de {@link Wire}. */
    public static List<String> choose(String chunkId, long tamanho, int count,
                                      Collection<Candidato> vivas, Set<String> exclude) {
        return choose(chunkId, tamanho, count, vivas, exclude, Wire.MARGEM_BYTES, Wire.ALFA);
    }

    /**
     * Mantém os candidatos não excluídos com {@code livre >= tamanho + margem}, ordena-os por
     * pontuação decrescente e devolve os ids dos primeiros {@code count} (ou menos, se não houver).
     */
    public static List<String> choose(String chunkId, long tamanho, int count, Collection<Candidato> vivas,
                                      Set<String> exclude, long margem, double alfa) {
        if (count <= 0) return List.of();
        record Pontuado(String id, double pontuacao) {}
        List<Pontuado> lista = new ArrayList<>();
        for (Candidato c : vivas) {
            if (exclude.contains(c.id())) continue;
            if (c.livre() < tamanho + margem) continue;
            lista.add(new Pontuado(c.id(), pontuacao(chunkId, c.id(), c.livre(), alfa)));
        }
        // Pontuação decrescente; em caso de empate (improvável) o id desempata, para ser determinístico
        lista.sort(Comparator.comparingDouble(Pontuado::pontuacao).reversed().thenComparing(Pontuado::id));
        List<String> escolhidas = new ArrayList<>();
        for (int i = 0; i < Math.min(count, lista.size()); i++) escolhidas.add(lista.get(i).id());
        return escolhidas;
    }

    /** {@code livre^alfa / -ln(u)}. Com alfa = 0 todas as réplicas que cabem têm o mesmo peso (1). */
    static double pontuacao(String chunkId, String replicaId, long livre, double alfa) {
        double peso = Math.pow((double) livre, alfa);
        return peso / -Math.log(u(chunkId, replicaId));
    }

    /** Número em ]0,1[ obtido dos primeiros 53 bits de SHA-256(chunkId + "|" + replicaId). */
    static double u(String chunkId, String replicaId) {
        byte[] h = sha256((chunkId + "|" + replicaId).getBytes(StandardCharsets.UTF_8));
        long v = ByteBuffer.wrap(h, 0, 8).getLong() >>> 11;   // 64 − 11 = 53 bits mais significativos
        return (v + 0.5) / (double) (1L << 53);              // nunca 0 nem 1, por isso -ln(u) ∈ ]0, +∞[
    }

    private static byte[] sha256(byte[] dados) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(dados);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}

package tpf;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Experiência 5: 4 réplicas com quotas de 8, 2, 4 e 6 MB (vazias), muitos chunkId, e em que fração
 * dos chunks cada réplica é a PRIMEIRA escolha de {@link Placement#choose}, para α = 0, 1 e 2.
 * Sem reservas: o espaço livre fica constante durante toda a medição.
 *
 * <pre>
 *   mvn -q compile exec:java "-Dexec.mainClass=tpf.ExperienciaColocacao" "-Dexec.args=10000"
 * </pre>
 *
 * Esperado (probabilidade ∝ livre^α):
 * <pre>
 *   α = 0   25 %  25 %  25 %  25 %
 *   α = 1   40 %  10 %  20 %  30 %
 *   α = 2   53 %   3 %  13 %  30 %      (64, 4, 16, 36 em 120)
 * </pre>
 */
public final class ExperienciaColocacao {

    private ExperienciaColocacao() {}

    static final long MB = 1024L * 1024L;

    public static void main(String[] args) {
        int n = args.length > 0 ? Integer.parseInt(args[0]) : 10_000;
        long tamanho = 65_536 + 16;   // um chunk típico: 16 × 4096 + tag
        List<Placement.Candidato> reps = List.of(
                new Placement.Candidato("r8", 8 * MB), new Placement.Candidato("r2", 2 * MB),
                new Placement.Candidato("r4", 4 * MB), new Placement.Candidato("r6", 6 * MB));

        System.out.printf(Locale.ROOT, "%d chunkId, tamanho %d B, margem %d B%n%n", n, tamanho, Wire.MARGEM_BYTES);
        System.out.printf(Locale.ROOT, "%-6s", "alfa");
        for (Placement.Candidato c : reps) System.out.printf(Locale.ROOT, "%21s", c.id() + " medido/esperado");
        System.out.println();
        for (double alfa : new double[]{0, 1, 2}) {
            Map<String, Double> medido = medir(reps, n, tamanho, alfa);
            Map<String, Double> esperado = esperado(reps, alfa);
            System.out.printf(Locale.ROOT, "%-6.1f", alfa);
            for (Placement.Candidato c : reps) {
                System.out.printf(Locale.ROOT, "%13.1f%% /%5.1f%%",100 * medido.get(c.id()), 100 * esperado.get(c.id()));
            }
            System.out.println();
        }
    }

    /** Fração dos n chunks em que cada réplica é a primeira escolha. */
    static Map<String, Double> medir(List<Placement.Candidato> reps, int n, long tamanho, double alfa) {
        Map<String, Integer> conta = new LinkedHashMap<>();
        for (Placement.Candidato c : reps) conta.put(c.id(), 0);
        for (String chunkId : chunkIds(n)) {
            List<String> e = Placement.choose(chunkId, tamanho, 1, reps, Set.of(), Wire.MARGEM_BYTES, alfa);
            conta.merge(e.get(0), 1, Integer::sum);
        }
        Map<String, Double> f = new LinkedHashMap<>();
        conta.forEach((id, k) -> f.put(id, k / (double) n));
        return f;
    }

    static Map<String, Double> esperado(List<Placement.Candidato> reps, double alfa) {
        double soma = 0;
        for (Placement.Candidato c : reps) soma += Math.pow(c.livre(), alfa);
        Map<String, Double> f = new LinkedHashMap<>();
        for (Placement.Candidato c : reps) f.put(c.id(), Math.pow(c.livre(), alfa) / soma);
        return f;
    }

    /** chunkId sintéticos: SHA-256 de "chunk-i" (64 hex, como os verdadeiros). */
    static List<String> chunkIds(int n) {
        List<String> l = new ArrayList<>(n);
        for (int i = 0; i < n; i++) l.add(ChunkCrypto.sha256Hex(("chunk-" + i).getBytes()));
        return l;
    }
}

package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

class PlacementTest {

    private static final long MB = 1024L * 1024L;
    private static final long MARGEM = 65536;
    private static final String CHUNK = ChunkCrypto.sha256Hex("x".getBytes());

    private static List<Placement.Candidato> quatro() {
        return List.of(new Placement.Candidato("r8", 8 * MB), new Placement.Candidato("r2", 2 * MB),
                new Placement.Candidato("r4", 4 * MB), new Placement.Candidato("r6", 6 * MB));
    }

    @Test
    void uEstaSempreEntreZeroEUm() {
        for (String id : ExperienciaColocacao.chunkIds(2000)) {
            double u = Placement.u(id, "r1");
            assertTrue(u > 0 && u < 1, "u=" + u);
        }
    }

    @Test
    void escolhaDeterministicaEIndependenteDaOrdemDosCandidatos() {
        List<Placement.Candidato> a = quatro();
        List<Placement.Candidato> b = List.of(a.get(3), a.get(1), a.get(0), a.get(2));
        for (String id : ExperienciaColocacao.chunkIds(200)) {
            List<String> e1 = Placement.choose(id, 70_000, 3, a, Set.of(), MARGEM, 1.0);
            assertEquals(e1, Placement.choose(id, 70_000, 3, a, Set.of(), MARGEM, 1.0));
            assertEquals(e1, Placement.choose(id, 70_000, 3, b, Set.of(), MARGEM, 1.0));
        }
    }

    @Test
    void devolveReplicasDistintasAteCount() {
        List<String> e = Placement.choose(CHUNK, 70_000, 3, quatro(), Set.of(), MARGEM, 1.0);
        assertEquals(3, e.size());
        assertEquals(3, new HashSet<>(e).size());
        assertEquals(4, Placement.choose(CHUNK, 70_000, 10, quatro(), Set.of(), MARGEM, 1.0).size());
    }

    @Test
    void respeitaExcludeEMargem() {
        List<Placement.Candidato> c = List.of(new Placement.Candidato("cabe", 70_000 + MARGEM),
                new Placement.Candidato("justo", 70_000 + MARGEM - 1), new Placement.Candidato("fora", 10 * MB));
        List<String> e = Placement.choose(CHUNK, 70_000, 3, c, Set.of("fora"), MARGEM, 1.0);
        assertEquals(List.of("cabe"), e);
    }

    @Test
    void semCandidatosDevolveVazio() {
        assertTrue(Placement.choose(CHUNK, 70_000, 3, List.of(), Set.of(), MARGEM, 1.0).isEmpty());
        assertTrue(Placement.choose(CHUNK, 70_000, 0, quatro(), Set.of(), MARGEM, 1.0).isEmpty());
    }

    /** Experiência 5: primeira escolha ∝ livre^α. */
    @Test
    void distribuicaoProporcionalAoEspacoLivre() {
        for (double alfa : new double[]{0, 1, 2}) {
            Map<String, Double> medido = ExperienciaColocacao.medir(quatro(), 10_000, 65_552, alfa);
            Map<String, Double> esperado = ExperienciaColocacao.esperado(quatro(), alfa);
            for (String id : medido.keySet()) {
                assertEquals(esperado.get(id), medido.get(id), 0.02, "alfa=" + alfa + " " + id);
            }
        }
        // com α = 1: cerca de 40 % para a de 8 MB e 10 % para a de 2 MB
        Map<String, Double> m = ExperienciaColocacao.medir(quatro(), 10_000, 65_552, 1.0);
        assertEquals(0.40, m.get("r8"), 0.02);
        assertEquals(0.10, m.get("r2"), 0.02);
    }

    @Test
    void comAlfaZeroUmaReplicaSemEspacoContinuaExcluida() {
        List<Placement.Candidato> c = List.of(new Placement.Candidato("cheia", 1000),
                new Placement.Candidato("vazia", 10 * MB));
        for (String id : ExperienciaColocacao.chunkIds(100)) {
            assertFalse(Placement.choose(id, 70_000, 2, c, Set.of(), MARGEM, 0.0).contains("cheia"));
        }
    }
}

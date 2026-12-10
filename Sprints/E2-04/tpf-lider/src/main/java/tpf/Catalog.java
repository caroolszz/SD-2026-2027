package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Catálogo do líder: para cada chunk, o intervalo de LSN, o tamanho, onde estão as cópias
 * confirmadas e o estado. Persistido em {@code catalogo.txt}, reescrito atomicamente
 * (temporário + {@code ATOMIC_MOVE}) a cada alteração e carregado no arranque.
 *
 * <p>Um chunk passa a DURAVEL quando o número de cópias confirmadas é pelo menos
 * {@code max(W_MIN, ⌊R/2⌋+1)}. Não volta a SELADO.
 *
 * <p><b>Concorrência.</b> Chamado pela thread de selagem ({@link #adicionar}), pelas threads do
 * WebSocket ({@link #confirmar}, via {@link Replicador}), pelas threads da JDA (/estado) e, no E2-04,
 * pelo reconciliador e pela recuperação. Todos os métodos são {@code synchronized}; a gravação é
 * feita dentro da mesma secção crítica, para o ficheiro nunca ficar com uma versão mais antiga do
 * que outra já gravada. As entradas são imutáveis: quem lê recebe uma fotografia coerente de cada
 * chunk (nunca uma entrada a meio de um ACK).
 *
 * <p><b>Manifesto (E2-04).</b> {@link #paraManifesto} serializa o catálogo inteiro e
 * {@link #deManifesto} reconstrói-o:
 * <pre>
 *   TPF-CATALOGO;&lt;R&gt;
 *   chunkId;lsnDe;lsnAte;tamanho;replicas;estado      (uma linha por chunk, como catalogo.txt)
 * </pre>
 */
public final class Catalog {

    /** Resultado de {@link #confirmar}. */
    public record Confirmacao(boolean novaCopia, boolean ficouDuravel, EntradaCatalogo entrada) {}

    private final Path ficheiro;
    private int r;                 // E2-04: /config r altera-o em execução
    private long alteracoes;       // E2-04: conta as alterações, para o reconciliador saber se publica o manifesto
    private final int wMin;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();

    public Catalog(Path ficheiro, int r, int wMin) throws IOException {
        this.ficheiro = ficheiro;
        this.r = r;
        this.wMin = wMin;
        if (Files.exists(ficheiro)) {
            for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
                if (linha.isBlank()) continue;
                EntradaCatalogo e = EntradaCatalogo.deLinha(linha);
                entradas.put(e.chunkId(), e);
            }
        }
    }

    public synchronized int r() { return r; }

    public synchronized int acksNecessarios() { return Wire.acksNecessarios(r, wMin); }

    /** /config r &lt;n&gt;: o reconciliador converge para o novo valor (repara ou remove cópias). */
    public synchronized void definirR(int novo) {
        if (novo < 1) throw new IllegalArgumentException("R tem de ser >= 1");
        r = novo;
        alteracoes++;
    }

    /** Número de alterações feitas desde o arranque (o reconciliador compara para saber se mudou). */
    public synchronized long alteracoes() { return alteracoes; }

    /** Novo chunk selado (estado SELADO, sem cópias). Devolve false se já existir. */
    public synchronized boolean adicionar(EntradaCatalogo e) throws IOException {
        if (entradas.containsKey(e.chunkId())) return false;
        entradas.put(e.chunkId(), e);
        try {
            gravarAtomico();
        } catch (IOException ex) {
            entradas.remove(e.chunkId());
            throw ex;
        }
        alteracoes++;
        return true;
    }

    /**
     * ACK válido de {@code replica} para {@code chunkId}: acrescenta-a às cópias e, se atingir
     * {@code max(W_MIN, maioria de R)}, passa o chunk a DURAVEL.
     *
     * @return null se o chunk não existir
     */
    public synchronized Confirmacao confirmar(String chunkId, String replica) throws IOException {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null) return null;
        if (e.replicas().contains(replica)) return new Confirmacao(false, false, e);
        boolean duravel = e.copias() + 1 >= acksNecessarios();
        EntradaCatalogo.Estado novo = duravel ? EntradaCatalogo.Estado.DURAVEL : e.estado();
        EntradaCatalogo nova = e.comReplica(replica, novo);
        entradas.put(chunkId, nova);
        try {
            gravarAtomico();
        } catch (IOException ex) {
            entradas.put(chunkId, e);
            throw ex;
        }
        alteracoes++;
        return new Confirmacao(true, e.estado() != novo, nova);
    }

    // ------------------------------------------------------------------
    // E2-04: métodos usados pelo reconciliador e pela recuperação
    // ------------------------------------------------------------------

    /**
     * Acrescenta uma cópia confirmada por outro caminho que não o ACK (ex.: INVENTARIO de uma réplica
     * que regressou). Também pode tornar o chunk DURAVEL. Devolve false se o chunk não existir ou a
     * réplica já lá estiver.
     */
    public synchronized boolean adicionarReplica(String chunkId, String replica) throws IOException {
        Confirmacao c = confirmar(chunkId, replica);
        return c != null && c.novaCopia();
    }

    /** Retira uma cópia (DELETE, POSSE_FALHOU, ou cópia que a réplica já não tem). O estado não volta a SELADO. */
    public synchronized boolean removerReplica(String chunkId, String replica) throws IOException {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null || !e.replicas().contains(replica)) return false;
        EntradaCatalogo nova = e.semReplica(replica);
        entradas.put(chunkId, nova);
        try {
            gravarAtomico();
        } catch (IOException ex) {
            entradas.put(chunkId, e);
            throw ex;
        }
        alteracoes++;
        return true;
    }

    /** Chunks que têm algum registo no intervalo [lsnDe, lsnAte], por ordem de LSN. */
    public synchronized List<EntradaCatalogo> chunksEntre(long lsnDe, long lsnAte) {
        List<EntradaCatalogo> l = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) {
            if (e.lsnAte() >= lsnDe && e.lsnDe() <= lsnAte) l.add(e);
        }
        l.sort(java.util.Comparator.comparingLong(EntradaCatalogo::lsnDe));
        return l;
    }

    /**
     * Cópias confirmadas do chunk em réplicas que não estão MORTA (VIVA e SUSPEITA contam).
     * Com a falha 4 ativa, contam só as VIVA. Uma réplica que o registo não conhece (removida, ou
     * ainda sem heartbeat desde o arranque) não conta.
     */
    public List<String> copiasNaoMortas(String chunkId, ReplicaRegistry registry) {
        List<String> l = new ArrayList<>();
        for (String id : copias(chunkId)) {
            ReplicaRegistry.InfoReplica i = registry.info(id);
            if (i == null) continue;
            if (i.estado() == HeartbeatMonitor.Estado.MORTA) continue;
            if (Falhas.SO_VIVAS && i.estado() != HeartbeatMonitor.Estado.VIVA) continue;
            l.add(id);
        }
        return l;
    }

    /** O catálogo inteiro em texto (UTF-8), para ser cifrado como manifesto. */
    public synchronized byte[] paraManifesto() {
        StringBuilder sb = new StringBuilder("TPF-CATALOGO;").append(r).append('\n');
        for (EntradaCatalogo e : entradas.values()) sb.append(e.paraLinha()).append('\n');
        return sb.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    /** Operação inversa de {@link #paraManifesto}: as entradas e o R que lá estavam. */
    public static Recuperado deManifesto(byte[] texto) {
        String[] linhas = new String(texto, java.nio.charset.StandardCharsets.UTF_8).split("\n");
        if (linhas.length == 0 || !linhas[0].startsWith("TPF-CATALOGO;")) {
            throw new IllegalArgumentException("manifesto sem cabeçalho TPF-CATALOGO");
        }
        int r = Integer.parseInt(linhas[0].substring("TPF-CATALOGO;".length()).strip());
        List<EntradaCatalogo> l = new ArrayList<>();
        for (int i = 1; i < linhas.length; i++) if (!linhas[i].isBlank()) l.add(EntradaCatalogo.deLinha(linhas[i]));
        return new Recuperado(r, l);
    }

    /** O que um manifesto contém. */
    public record Recuperado(int r, List<EntradaCatalogo> entradas) {}

    /** Recuperação total, passo 4: carrega o catálogo do manifesto só em memória (gravado no fim, com substituir). */
    public synchronized void carregarRecuperado(Recuperado rec) {
        entradas.clear();
        for (EntradaCatalogo e : rec.entradas()) entradas.put(e.chunkId(), e);
        r = rec.r();
        alteracoes++;
    }

    /** Réplicas com cópia confirmada do chunk (vazia se não existir). */
    public synchronized List<String> copias(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? List.of() : e.replicas();
    }

    public synchronized EntradaCatalogo entrada(String chunkId) {
        return entradas.get(chunkId);
    }

    public synchronized boolean contem(String chunkId) {
        return entradas.containsKey(chunkId);
    }

    public synchronized List<EntradaCatalogo> listar() {
        return new ArrayList<>(entradas.values());
    }

    /** Reescreve {@code catalogo.txt} inteiro: temporário + fsync + ATOMIC_MOVE. */
    public synchronized void gravarAtomico() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) sb.append(e.paraLinha()).append('\n');
        Ficheiros.gravarAtomico(ficheiro, sb.toString());
    }
}

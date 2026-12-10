package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Caminho de escrita replicada, depois de o chunk ser selado e gravado em {@code selados/}:
 *
 * <pre>
 *   1. entra no catálogo como SELADO
 *   2. ronda k: reserveAndChoose(chunkId, tamanho, R − confirmadas, tentadas)
 *        menos réplicas do que as que faltam → SUBREPLICADO; envia às disponíveis
 *   3. STORE;&lt;chunkId&gt;;&lt;hdrB64&gt;;&lt;binB64&gt; em tpf-r-&lt;id&gt; de cada escolhida
 *   4. ACK;&lt;id&gt;;&lt;chunkId&gt;;&lt;sha256&gt; só é aceite se
 *        - &lt;id&gt; = id AUTENTICADO da ligação que o enviou
 *        - essa réplica recebeu o STORE deste chunk
 *        - sha256 = chunkId
 *      → réplica acrescentada às cópias no catálogo; reserva passa a usados
 *   5. cópias ≥ max(W_MIN, ⌊R/2⌋+1) → DURAVEL
 *   6. ao fim de ACK_TIMEOUT_MS, com menos de R cópias: liberta as reservas pendentes e faz a
 *      ronda k+1, excluindo todas as réplicas já tentadas. Até R cópias ou MAX_RONDAS rondas
 *      (continua mesmo depois de DURAVEL).
 *   7. o catálogo é reescrito atomicamente a cada alteração ({@link Catalog})
 * </pre>
 *
 * <p><b>Concorrência.</b> {@link #novoChunk} corre na thread que sela (temporizador de selagem,
 * JDA ou rajada), {@link #onAck} nas threads do WebSocket e {@link #expirou} na thread
 * "replicacao". Os métodos públicos são {@code synchronized} no Replicador, que protege
 * {@code emCurso}. Dentro dessa secção chama o {@link Catalog} e o {@link ReplicaRegistry} (cada um
 * com o seu monitor), sempre por esta ordem: Replicador → Catalog/ReplicaRegistry. Nenhum deles
 * chama o Replicador, por isso não há ciclos de locks (nem deadlocks).
 */
public final class Replicador implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Replicador.class);

    /** Escrita de um chunk ainda em curso (há rondas por fazer). Protegida pelo monitor do Replicador. */
    private static final class Escrita {
        final String chunkId;
        final long tamanho;
        final String store;                                    // a mensagem STORE completa
        final Set<String> tentadas = new LinkedHashSet<>();    // receberam STORE (em qualquer ronda)
        final Set<String> pendentes = new LinkedHashSet<>();   // STORE desta ronda, sem ACK, com reserva
        int ronda;
        int maxRondas;                                         // E2-04: uma reparação tem só 1 ronda
        ScheduledFuture<?> timeout;

        Escrita(String chunkId, long tamanho, String store, int maxRondas) {
            this.chunkId = chunkId;
            this.tamanho = tamanho;
            this.store = store;
            this.maxRondas = maxRondas;
        }
    }

    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final Publicador hub;
    private final Eventos eventos;
    private final long ackTimeoutMs;
    private final int maxRondas;
    private final ScheduledExecutorService relogio;
    private final Map<String, Escrita> emCurso = new HashMap<>();

    public Replicador(Catalog catalog, ReplicaRegistry registry, Publicador hub, Eventos eventos,
                      long ackTimeoutMs, int maxRondas) {
        if (maxRondas < 1 || ackTimeoutMs < 1) throw new IllegalArgumentException("MAX_RONDAS e ACK_TIMEOUT_MS > 0");
        this.catalog = catalog;
        this.registry = registry;
        this.hub = hub;
        this.eventos = eventos;
        this.ackTimeoutMs = ackTimeoutMs;
        this.maxRondas = maxRondas;
        this.relogio = Executors.newSingleThreadScheduledExecutor(t -> {
            Thread th = new Thread(t, "replicacao");
            th.setDaemon(true);
            return th;
        });
    }

    // ------------------------------------------------------------------
    // Entrada: chunk acabado de selar
    // ------------------------------------------------------------------

    /** Passos 1–3 para um chunk acabado de selar. Chamado por {@link Arquivo} depois de gravar em selados/. */
    public synchronized void novoChunk(Sealed s, long lsnDe, long lsnAte) {
        long tamanho = s.ciphertext().length;
        try {
            catalog.adicionar(EntradaCatalogo.nova(s.id(), lsnDe, lsnAte, tamanho));
        } catch (IOException e) {
            eventos.registar("ERRO", "catálogo: não foi possível acrescentar " + s.id() + ": " + e.getMessage());
            return;
        }
        String hdr = s.cabecalho() + "\n";   // exatamente o conteúdo do .hdr do líder
        iniciar(s.id(), tamanho, mensagemStore(s.id(), hdr.getBytes(java.nio.charset.StandardCharsets.US_ASCII),
                s.ciphertext()));
    }

    /**
     * Arranque do líder: um chunk de selados/ que já está no catálogo mas sem cópias suficientes e
     * sem escrita em curso (ex.: selado no E2-02, ou o líder parou a meio da escrita). Volta ao passo 2.
     */
    public synchronized void retomar(Path selados, String chunkId) throws IOException {
        if (emCurso.containsKey(chunkId)) return;
        EntradaCatalogo e = catalog.entrada(chunkId);
        if (e == null || !e.subreplicado(catalog.r())) return;
        byte[] bin = Files.readAllBytes(selados.resolve(chunkId + Sealed.EXT_BIN));
        byte[] hdr = Files.readAllBytes(selados.resolve(chunkId + Sealed.EXT_HDR));
        Escrita w = new Escrita(chunkId, bin.length, mensagemStore(chunkId, hdr, bin), maxRondas);
        w.tentadas.addAll(e.replicas());   // as que já têm cópia não voltam a ser escolhidas
        emCurso.put(chunkId, w);
        ronda(w);
    }

    static String mensagemStore(String chunkId, byte[] hdr, byte[] bin) {
        Base64.Encoder b64 = Base64.getEncoder();
        return "STORE;" + chunkId + ";" + b64.encodeToString(hdr) + ";" + b64.encodeToString(bin);
    }

    private void iniciar(String chunkId, long tamanho, String store) {
        Escrita w = new Escrita(chunkId, tamanho, store, maxRondas);
        emCurso.put(chunkId, w);
        ronda(w);
    }

    // ------------------------------------------------------------------
    // E2-04: reparação pedida pelo reconciliador
    // ------------------------------------------------------------------

    /**
     * Reparação de um chunk subreplicado: escolhe destinos com reserveAndChoose, excluindo todas as
     * réplicas que já têm o chunk, e envia STORE. Os ACK seguem o mesmo caminho da E2-03
     * ({@link #onAck}). Faz uma só ronda: se faltar alguma cópia, a ronda seguinte do reconciliador
     * volta a tentar.
     *
     * <p>Decide dentro do monitor do Replicador, o mesmo do onAck: as cópias são contadas e os
     * destinos escolhidos sem que um ACK possa mudar o catálogo a meio.
     *
     * @return os destinos (vazia se o chunk já tem uma escrita em curso ou se não há candidatos)
     */
    public synchronized List<String> reparar(String chunkId, long tamanho, String store) {
        if (emCurso.containsKey(chunkId)) return List.of();
        EntradaCatalogo e = catalog.entrada(chunkId);
        if (e == null) return List.of();
        int vivas = catalog.copiasNaoMortas(chunkId, registry).size();
        int faltam = catalog.r() - vivas;
        if (faltam <= 0) return List.of();
        Escrita w = new Escrita(chunkId, tamanho, store, 1);
        w.tentadas.addAll(e.replicas());   // quem já tem o chunk (mesmo MORTA) não é destino
        // Decisão do grupo: uma SUSPEITA conta como cópia, mas não é destino de reparação (não deve estar a responder)
        Set<String> excluir = new java.util.HashSet<>(w.tentadas);
        for (ReplicaRegistry.InfoReplica i : registry.listar()) {
            if (i.estado() != HeartbeatMonitor.Estado.VIVA) excluir.add(i.id());
        }
        List<String> destinos = registry.reserveAndChoose(chunkId, tamanho, faltam, excluir);
        if (destinos.isEmpty()) return List.of();
        emCurso.put(chunkId, w);
        w.ronda = 1;
        for (String id : destinos) {
            w.tentadas.add(id);
            w.pendentes.add(id);
            hub.publish(Wire.topicoReplica(id), store);
        }
        w.timeout = relogio.schedule(() -> expirou(w, 1), ackTimeoutMs, TimeUnit.MILLISECONDS);
        return destinos;
    }

    /** Há uma escrita (nova ou reparação) em curso deste chunk? */
    public synchronized boolean emCurso(String chunkId) {
        return emCurso.containsKey(chunkId);
    }

    /** Cópias que contam para R: em réplicas não MORTA (E2-04). */
    private int copiasValidas(String chunkId) {
        return catalog.copiasNaoMortas(chunkId, registry).size();
    }

    // ------------------------------------------------------------------
    // Rondas
    // ------------------------------------------------------------------

    /** Passos 2–3 (e 6, nas rondas seguintes). Chamado com o monitor do Replicador. */
    private void ronda(Escrita w) {
        w.ronda++;
        int r = catalog.r();
        int confirmadas = copiasValidas(w.chunkId);
        int faltam = r - confirmadas;
        List<String> escolhidas = registry.reserveAndChoose(w.chunkId, w.tamanho, faltam, w.tentadas);
        eventos.registar("RONDA", w.chunkId + " " + w.ronda + " escolhidas=" + escolhidas);
        if (escolhidas.size() < faltam) {
            eventos.registar("SUBREPLICADO", w.chunkId + " " + (confirmadas + escolhidas.size()) + "/" + r);
        }
        for (String id : escolhidas) {
            w.tentadas.add(id);
            w.pendentes.add(id);
            int entregues = hub.publish(Wire.topicoReplica(id), w.store);
            eventos.registar("STORE", w.chunkId + " -> " + id + (entregues == 0 ? " (não subscrito)" : ""));
        }
        final int k = w.ronda;
        w.timeout = relogio.schedule(() -> expirou(w, k), ackTimeoutMs, TimeUnit.MILLISECONDS);
    }

    /** Thread "replicacao": passou ACK_TIMEOUT_MS desde a ronda k. */
    private synchronized void expirou(Escrita w, int k) {
        if (emCurso.get(w.chunkId) != w || w.ronda != k) return;   // já terminou ou já está noutra ronda
        libertarPendentes(w);
        int copias = copiasValidas(w.chunkId);
        if (copias < catalog.r() && w.ronda < w.maxRondas) {
            ronda(w);
        } else {
            terminar(w);
        }
    }

    private void libertarPendentes(Escrita w) {
        for (String id : w.pendentes) registry.libertar(id, w.tamanho);
        w.pendentes.clear();
    }

    private void terminar(Escrita w) {
        if (w.timeout != null) w.timeout.cancel(false);
        libertarPendentes(w);
        emCurso.remove(w.chunkId);
        int copias = copiasValidas(w.chunkId);
        if (copias < catalog.r() && w.maxRondas > 1) {   // numa reparação quem regista é o reconciliador
            eventos.registar("SUBREPLICADO", w.chunkId + " " + copias + "/" + catalog.r() + " (fim, " + w.ronda + " rondas)");
        }
    }

    // ------------------------------------------------------------------
    // ACK
    // ------------------------------------------------------------------

    /**
     * {@code ACK;<id>;<chunkId>;<sha256>} entregue pelo hub com o id AUTENTICADO da ligação.
     * O {@code <id>} escrito na mensagem só serve para ser comparado com esse.
     */
    public synchronized void onAck(String idAutenticado, String mensagem) {
        String[] p = mensagem.split(";", -1);
        if (p.length != 4) {
            rejeitar("?", idAutenticado, "ACK mal formado");
            return;
        }
        String idMensagem = p[1], chunkId = p[2], hash = p[3];

        // (a) o id da mensagem tem de ser o da ligação: uma réplica não confirma por outra
        if (!idMensagem.equals(idAutenticado)) {
            rejeitar(chunkId, idAutenticado, "id " + idMensagem + " diferente do da ligação");
            return;
        }
        // (b) só conta se esta réplica recebeu o STORE deste chunk (numa escrita ainda em curso)
        Escrita w = emCurso.get(chunkId);
        if (w == null || !w.tentadas.contains(idAutenticado)) {
            if (catalog.copias(chunkId).contains(idAutenticado)) return;   // ACK repetido de uma cópia já contada
            rejeitar(chunkId, idAutenticado, w == null && catalog.contem(chunkId)
                    ? "fora de tempo (escrita já terminada)" : "sem STORE");
            return;
        }
        // (c) o hash calculado pela réplica tem de ser o chunkId
        if (!hash.equals(chunkId)) {
            if (w.pendentes.remove(idAutenticado)) registry.libertar(idAutenticado, w.tamanho);
            rejeitar(chunkId, idAutenticado, "hash " + abreviar(hash) + " diferente do chunkId");
            return;
        }
        if (catalog.copias(chunkId).contains(idAutenticado)) return;   // repetido

        boolean tinhaReserva = w.pendentes.remove(idAutenticado);
        Catalog.Confirmacao c;
        try {
            c = catalog.confirmar(chunkId, idAutenticado);
        } catch (IOException e) {
            eventos.registar("ERRO", "catálogo: não foi possível confirmar " + chunkId + " em " + idAutenticado
                    + ": " + e.getMessage());
            if (tinhaReserva) w.pendentes.add(idAutenticado);
            return;
        }
        if (tinhaReserva) registry.confirmarReserva(idAutenticado, w.tamanho);
        else registry.contabilizar(idAutenticado, w.tamanho);   // ACK de uma ronda anterior, já expirada

        eventos.registar("ACK", chunkId + " " + idAutenticado);
        if (c.ficouDuravel()) {
            eventos.registar("DURAVEL", chunkId + " copias=" + c.entrada().copias() + "/" + catalog.r());
        }
        if (copiasValidas(chunkId) >= catalog.r()) terminar(w);
    }

    private void rejeitar(String chunkId, String id, String motivo) {
        eventos.registar("ACK-REJEITADO", chunkId + " " + id + " " + motivo);
    }

    private static String abreviar(String s) {
        return s.length() > 12 ? s.substring(0, 12) + "…" : s;
    }

    /** Chunks com escrita em curso (para /estado e testes). */
    public synchronized int emCurso() {
        return emCurso.size();
    }

    @Override
    public void close() {
        relogio.shutdownNow();
        log.debug("Temporizadores de ACK cancelados");
    }
}

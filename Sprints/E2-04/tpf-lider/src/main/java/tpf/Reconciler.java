package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reconciliador periódico (E2-04): mantém as R cópias de cada chunk ao longo do tempo.
 *
 * <pre>
 *   ronda() a cada RECONCILIACAO_MS, na thread "reconciliador", por esta ordem:
 *     1. repararSubreplicados()  cópias em réplicas não MORTA &lt; R → SUBREPLICADO, fila (menos cópias
 *                                primeiro), até REPARACOES_POR_RONDA: bytes de selados/ (ou FETCH a uma
 *                                réplica viva, com o hash verificado) → STORE → REPARACAO
 *     2. removerExcesso()        &gt; R → EXCESSO, DELETE às de menos espaço livre → REMOVIDO
 *     3. desafiarPosse()         um POSSE? por ronda; resposta errada ou ausente → POSSE_FALHOU
 *     4. publicarManifesto()     se o catálogo mudou, ou a cada MANIFESTO_MS → MANIFESTO
 *   onInventario()  em cada INVENTARIO (threads do hub)
 *   onPosse()       em cada POSSE (threads do hub)
 * </pre>
 *
 * <p><b>Concorrência.</b> As rondas correm sempre na mesma thread (uma de cada vez). onInventario e
 * onPosse correm nas threads do hub. O estado partilhado está no {@link Catalog} e no
 * {@link ReplicaRegistry} (synchronized, entradas imutáveis); os desafios pendentes num
 * ConcurrentHashMap. A decisão de reparar (contar cópias, escolher e reservar destinos, enviar STORE)
 * é feita em {@link Replicador#reparar}, dentro do monitor do Replicador, o mesmo que processa os ACK:
 * o reconciliador nunca decide com uma contagem lida a meio da atualização de um ACK. Chunks com
 * uma escrita em curso (STORE à espera de ACK) são saltados.
 */
public final class Reconciler implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Reconciler.class);

    /** Um desafio de posse enviado e ainda sem resposta. */
    private record PosseEnviada(String replica, Desafios.Desafio desafio, long enviadoEm) {}

    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final Replicador replicador;
    private final Publicador hub;
    private final Eventos eventos;
    private final Desafios desafios;
    private final Recovery recovery;
    private final ChunkCrypto crypto;
    private final Path selados;
    private final Path ficheiroVersao;
    /** Se a réplica tem neste momento uma ligação autenticada ao hub (PubSubHub::ligada). */
    private final java.util.function.Predicate<String> ligada;
    private final ScheduledExecutorService relogio;
    private final Random aleatorio = new Random();

    private final Map<String, PosseEnviada> possePendente = new ConcurrentHashMap<>();
    /** Último número de cópias com que cada chunk foi registado como SUBREPLICADO (para não repetir o evento a cada ronda). */
    private final Map<String, Integer> subreplicadoAnunciado = new HashMap<>();
    private final Set<String> replicasMortasVistas = ConcurrentHashMap.newKeySet();

    private volatile long versaoManifesto;
    private long alteracoesPublicadas = -1;
    private long ultimaPublicacao;
    private volatile int reparacoesUltimaRonda;
    private volatile boolean ativo;

    public Reconciler(Catalog catalog, ReplicaRegistry registry, Replicador replicador, Publicador hub, Eventos eventos,
                      Desafios desafios, Recovery recovery, ChunkCrypto crypto, Path selados, Path ficheiroVersao,
                      java.util.function.Predicate<String> ligada) throws IOException {
        this.ligada = ligada;
        this.catalog = catalog;
        this.registry = registry;
        this.replicador = replicador;
        this.hub = hub;
        this.eventos = eventos;
        this.desafios = desafios;
        this.recovery = recovery;
        this.crypto = crypto;
        this.selados = selados;
        this.ficheiroVersao = ficheiroVersao;
        this.versaoManifesto = Files.exists(ficheiroVersao)
                ? Long.parseLong(Files.readString(ficheiroVersao).strip()) : 0;
        this.relogio = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "reconciliador");
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * Começa as rondas. A primeira só corre depois de {@code atrasoInicialMs} (MORTA_MS no arranque):
     * antes disso o líder ainda não recebeu os heartbeats e contaria todas as cópias como perdidas.
     */
    public void iniciar(long atrasoInicialMs) {
        relogio.scheduleWithFixedDelay(this::rondaSegura, atrasoInicialMs, Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
        relogio.schedule(() -> {
            ativo = true;
            // Sincroniza com todas as réplicas: os INVENTARIO espontâneos de antes do arranque terminar foram ignorados
            hub.publish(Wire.TOPICO_CTL, new Wire.PedidoInventario("0").encode());
        }, atrasoInicialMs, TimeUnit.MILLISECONDS);
    }

    public long versaoManifesto() { return versaoManifesto; }

    public int reparacoesUltimaRonda() { return reparacoesUltimaRonda; }

    private void rondaSegura() {
        try {
            ronda();
        } catch (RuntimeException e) {
            log.error("Erro numa ronda do reconciliador", e);
            eventos.registar("ERRO", "reconciliador: " + e);
        }
    }

    /** Uma ronda completa (pública para os testes poderem chamá-la sem esperar pelo temporizador). */
    public void ronda() {
        anotarMortas();
        repararSubreplicados();
        removerExcesso();
        desafiarPosse();
        publicarManifesto(false);
    }

    private void anotarMortas() {
        for (ReplicaRegistry.InfoReplica i : registry.listar()) {
            if (i.estado() == HeartbeatMonitor.Estado.MORTA) replicasMortasVistas.add(i.id());
        }
    }

    // ------------------------------------------------------------------
    // 1. Reparação
    // ------------------------------------------------------------------

    private record Falta(EntradaCatalogo entrada, int copias) {}

    void repararSubreplicados() {
        int r = catalog.r();
        PriorityQueue<Falta> fila = new PriorityQueue<>(Comparator.comparingInt(Falta::copias)
                .thenComparingLong(f -> f.entrada().lsnDe()));
        Set<String> vistos = new HashSet<>();
        for (EntradaCatalogo e : catalog.listar()) {
            vistos.add(e.chunkId());
            if (replicador.emCurso(e.chunkId())) continue;
            int n = catalog.copiasNaoMortas(e.chunkId(), registry).size();
            if (n >= r) {
                subreplicadoAnunciado.remove(e.chunkId());
                continue;
            }
            Integer antes = subreplicadoAnunciado.put(e.chunkId(), n);
            if (antes == null || antes != n) eventos.registar("SUBREPLICADO", e.chunkId() + " " + n + "/" + r);
            fila.add(new Falta(e, n));
        }
        subreplicadoAnunciado.keySet().retainAll(vistos);

        int feitas = 0;
        while (!fila.isEmpty() && feitas < Wire.REPARACOES_POR_RONDA) {
            Falta f = fila.poll();
            if (reparar(f.entrada())) feitas++;
        }
        reparacoesUltimaRonda = feitas;
    }

    /** Repara um chunk: bytes de selados/ ou, se lá não estiverem, FETCH a uma réplica viva (hash verificado). */
    private boolean reparar(EntradaCatalogo e) {
        String id = e.chunkId();
        byte[] hdr, bin;
        String origem;
        try {
            if (Files.exists(selados.resolve(id + Sealed.EXT_BIN)) && Files.exists(selados.resolve(id + Sealed.EXT_HDR))) {
                bin = Files.readAllBytes(selados.resolve(id + Sealed.EXT_BIN));
                hdr = Files.readAllBytes(selados.resolve(id + Sealed.EXT_HDR));
                origem = "selados";
            } else {
                Recovery.Obtido o = recovery.obterBytes(id);   // FETCH + SHA-256 = chunkId
                if (o == null) {
                    eventos.registar("ERRO", "reparação de " + id + ": nenhuma cópia válida disponível");
                    return false;
                }
                bin = o.sealed().ciphertext();
                hdr = (o.sealed().cabecalho() + "\n").getBytes(StandardCharsets.US_ASCII);
                origem = o.replica();
            }
        } catch (IOException ex) {
            eventos.registar("ERRO", "reparação de " + id + ": " + ex.getMessage());
            return false;
        }
        List<String> destinos = replicador.reparar(id, bin.length, Replicador.mensagemStore(id, hdr, bin));
        for (String d : destinos) eventos.registarCampos("REPARACAO", id, origem, d);
        return !destinos.isEmpty();
    }

    // ------------------------------------------------------------------
    // 2. Excesso
    // ------------------------------------------------------------------

    void removerExcesso() {
        int r = catalog.r();
        for (EntradaCatalogo e : catalog.listar()) {
            if (replicador.emCurso(e.chunkId())) continue;
            List<String> copias = catalog.copiasNaoMortas(e.chunkId(), registry);
            if (copias.size() <= r) continue;
            eventos.registarCampos("EXCESSO", e.chunkId(), copias.size() + "/" + r);
            // menos espaço livre primeiro: quem está mais cheio é quem liberta
            copias.sort(Comparator.comparingLong((String id) -> {
                ReplicaRegistry.InfoReplica i = registry.info(id);
                return i == null ? Long.MIN_VALUE : i.livre();
            }).thenComparing(id -> id));
            for (int k = 0; k < copias.size() - r; k++) apagar(e, copias.get(k), "excesso");
        }
    }

    private void apagar(EntradaCatalogo e, String replica, String motivo) {
        try {
            catalog.removerReplica(e.chunkId(), replica);
        } catch (IOException ex) {
            eventos.registar("ERRO", "catálogo: " + ex.getMessage());
            return;
        }
        hub.publish(Wire.topicoReplica(replica), new Wire.Delete(e.chunkId()).encode());
        registry.descontar(replica, e.tamanho());
        eventos.registarCampos("REMOVIDO", e.chunkId(), replica, motivo);
    }

    // ------------------------------------------------------------------
    // 3. Desafios de posse
    // ------------------------------------------------------------------

    void desafiarPosse() {
        // Só réplicas VIVA: desafiar uma SUSPEITA daria falsos POSSE_FALHOU (e reparações) por um simples atraso
        List<String> vivas = new ArrayList<>();
        for (ReplicaRegistry.InfoReplica i : registry.listar()) {
            if (i.estado() == HeartbeatMonitor.Estado.VIVA && ligada.test(i.id())) vivas.add(i.id());
        }
        if (vivas.isEmpty()) return;
        java.util.Collections.shuffle(vivas, aleatorio);
        for (String replica : vivas) {
            List<String> chunks = new ArrayList<>();
            for (EntradaCatalogo e : catalog.listar()) if (e.replicas().contains(replica)) chunks.add(e.chunkId());
            Desafios.Desafio d;
            try {
                d = desafios.usarUm(chunks);
            } catch (IOException ex) {
                eventos.registar("ERRO", "desafios.txt: " + ex.getMessage());
                return;
            }
            if (d == null) continue;   // esta réplica não tem chunks com desafios por usar: tenta outra
            String pedido = "posse-" + System.nanoTime();
            possePendente.put(pedido, new PosseEnviada(replica, d, System.currentTimeMillis()));
            hub.publish(Wire.topicoReplica(replica),
                    new Wire.PedidoPosse(pedido, d.chunkId(), d.inicio(), d.comprimento(), d.nonceB64()).encode());
            relogio.schedule(() -> semResposta(pedido), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            return;   // um desafio por ronda
        }
    }

    /**
     * Sem resposta em ACK_TIMEOUT_MS. Só conta como POSSE_FALHOU se a réplica mostrou que estava a
     * funcionar (mandou um HB depois do desafio) e mesmo assim não respondeu. Se não mandou HB, se se
     * desligou ou se já não está VIVA, é uma réplica parada ou em baixo, e isso é o heartbeat que
     * decide (SUSPEITA não repara, MORTA repara). Sem esta regra, uma réplica parada uns segundos
     * (kill -STOP) ou a reiniciar perderia uma cópia por causa de um desafio (visto na Falha 4).
     */
    private void semResposta(String pedido) {
        PosseEnviada p = possePendente.remove(pedido);
        if (p == null) return;
        ReplicaRegistry.InfoReplica i = registry.info(p.replica());
        if (!ligada.test(p.replica()) || i == null || i.estado() != HeartbeatMonitor.Estado.VIVA
                || i.ultimoHb() < p.enviadoEm()) {
            eventos.registarCampos("POSSE_SEM_RESPOSTA", p.desafio().chunkId(), p.replica(), "réplica em baixo: decide o heartbeat");
            return;
        }
        posseFalhou(p, "sem resposta em " + Wire.ACK_TIMEOUT_MS + " ms");
    }

    /** POSSE;&lt;replica&gt;;&lt;pedido&gt;;&lt;hash&gt; (thread do hub, com o id autenticado). */
    public void onPosse(String idAutenticado, Wire.Posse p) {
        PosseEnviada pend = possePendente.get(p.pedido());
        if (pend == null || !pend.replica().equals(idAutenticado)) return;   // atrasada, repetida ou de outra réplica
        possePendente.remove(p.pedido());
        if (p.hash().equals(pend.desafio().esperado())) {
            eventos.registarCampos("POSSE_OK", pend.desafio().chunkId(), idAutenticado);
        } else {
            posseFalhou(pend, "resposta errada");
        }
    }

    /**
     * A cópia não passou no desafio: sai do catálogo (a reparação acontece na ronda seguinte) e
     * recebe DELETE, para essa réplica não continuar a anunciá-la nem a ser confundida com uma cópia boa.
     */
    private void posseFalhou(PosseEnviada p, String motivo) {
        String chunk = p.desafio().chunkId();
        eventos.registarCampos("POSSE_FALHOU", chunk, p.replica(), motivo);
        EntradaCatalogo e = catalog.entrada(chunk);
        if (e != null && e.replicas().contains(p.replica())) apagar(e, p.replica(), "posse");
    }

    // ------------------------------------------------------------------
    // 4. Manifesto
    // ------------------------------------------------------------------

    /**
     * Serializa o catálogo, cifra-o com ChunkCrypto (o mesmo HKDF, AES-256-GCM e aad dos chunks),
     * incrementa a versão (persistida em manifesto.versao) e envia MANIFESTO às réplicas vivas.
     * A versão vai também DENTRO do texto cifrado: uma réplica não consegue fazer passar um
     * manifesto antigo como novo só por mudar o campo &lt;versao&gt; da mensagem.
     */
    synchronized void publicarManifesto(boolean forcar) {
        long alteracoes = catalog.alteracoes();
        long agora = System.currentTimeMillis();
        if (!forcar && alteracoes == alteracoesPublicadas && agora - ultimaPublicacao < Wire.MANIFESTO_MS) return;
        List<String> destinos = new ArrayList<>();
        for (ReplicaRegistry.InfoReplica i : registry.listar()) {
            if (i.estado() != HeartbeatMonitor.Estado.MORTA) destinos.add(i.id());
        }
        if (destinos.isEmpty()) return;
        long versao = versaoManifesto + 1;
        byte[] catalogo = catalog.paraManifesto();
        byte[] cab = ("TPF-MANIFESTO;" + versao + "\n").getBytes(StandardCharsets.UTF_8);
        byte[] texto = new byte[cab.length + catalogo.length];
        System.arraycopy(cab, 0, texto, 0, cab.length);
        System.arraycopy(catalogo, 0, texto, cab.length, catalogo.length);
        Sealed s;
        try {
            s = crypto.seal(texto);
            Ficheiros.gravarAtomico(ficheiroVersao, Long.toString(versao));
        } catch (GeneralSecurityException | IOException ex) {
            eventos.registar("ERRO", "manifesto: " + ex.getMessage());
            return;
        }
        versaoManifesto = versao;
        alteracoesPublicadas = alteracoes;
        ultimaPublicacao = agora;
        String msg = Wire.Manifesto.de(versao, s).encode();
        for (String id : destinos) hub.publish(Wire.topicoReplica(id), msg);
        eventos.registarCampos("MANIFESTO", versao, catalog.listar().size() + " chunks -> " + destinos);
    }

    /** Depois de uma recuperação total: a próxima versão tem de ser superior à mais alta recuperada. */
    void continuarVersao(long recuperada) throws IOException {
        versaoManifesto = Math.max(versaoManifesto, recuperada);
        Ficheiros.gravarAtomico(ficheiroVersao, Long.toString(versaoManifesto));
    }

    /**
     * Abre um manifesto recebido de uma réplica: hash antes de decifrar, depois ChunkCrypto.open
     * (versão da chave, aad, tag GCM) e, por fim, a versão escrita lá dentro tem de ser a da mensagem.
     */
    static Catalog.Recuperado abrirManifesto(ChunkCrypto crypto, Wire.Manifesto m) throws GeneralSecurityException {
        Sealed s = m.paraSealed();
        if (!ChunkCrypto.sha256Hex(s.ciphertext()).equals(m.chunkId())) {
            throw new GeneralSecurityException("SHA-256 do manifesto não é o chunkId");
        }
        byte[] texto = crypto.open(s);
        String t = new String(texto, StandardCharsets.UTF_8);
        int nl = t.indexOf('\n');
        if (nl < 0 || !t.startsWith("TPF-MANIFESTO;")) throw new GeneralSecurityException("manifesto sem cabeçalho");
        long versaoDentro = Long.parseLong(t.substring("TPF-MANIFESTO;".length(), nl).strip());
        if (versaoDentro != m.versao()) {
            throw new GeneralSecurityException("versão " + m.versao() + " na mensagem mas " + versaoDentro + " no manifesto");
        }
        return Catalog.deManifesto(t.substring(nl + 1).getBytes(StandardCharsets.UTF_8));
    }

    // ------------------------------------------------------------------
    // INVENTARIO
    // ------------------------------------------------------------------

    /** INVENTARIO espontâneo (após cada ligação) ou resposta a INVENTARIO?, na thread do hub. */
    public void onInventario(String replica, List<String> chunkIds) {
        if (!ativo) return;   // antes da 1.ª ronda: o catálogo ainda pode estar a ser completado
        aplicarInventario(replica, chunkIds);
    }

    /**
     * Acrescenta ao catálogo as cópias de chunks conhecidos que ainda não estavam registadas, retira as
     * que o catálogo atribui à réplica mas ela já não tem (são reparadas na ronda seguinte) e envia
     * DELETE dos chunks que o catálogo não conhece. Também usado pela recuperação total.
     */
    void aplicarInventario(String replica, List<String> chunkIds) {
        Set<String> tem = new HashSet<>(chunkIds);
        int acrescentadas = 0, emFalta = 0, desconhecidos = 0;
        ReplicaRegistry.InfoReplica info = registry.info(replica);
        if ((info != null && info.estado() == HeartbeatMonitor.Estado.MORTA) || replicasMortasVistas.remove(replica)) {
            eventos.registarCampos("REGRESSO", replica, chunkIds.size() + " chunks");
        }
        try {
            for (String c : tem) {
                EntradaCatalogo e = catalog.entrada(c);
                if (e == null) {
                    hub.publish(Wire.topicoReplica(replica), new Wire.Delete(c).encode());
                    eventos.registarCampos("REMOVIDO", c, replica, "desconhecido");
                    desconhecidos++;
                } else if (!e.replicas().contains(replica)) {
                    if (catalog.adicionarReplica(c, replica)) acrescentadas++;
                }
            }
            for (EntradaCatalogo e : catalog.listar()) {
                if (e.replicas().contains(replica) && !tem.contains(e.chunkId()) && !replicador.emCurso(e.chunkId())) {
                    catalog.removerReplica(e.chunkId(), replica);
                    emFalta++;
                }
            }
        } catch (IOException ex) {
            eventos.registar("ERRO", "catálogo: " + ex.getMessage());
        }
        eventos.registar("INVENTARIO", replica + " " + chunkIds.size() + " chunks; acrescentadas=" + acrescentadas
                + " em falta na réplica=" + emFalta + " desconhecidos=" + desconhecidos);
    }

    @Override
    public void close() {
        relogio.shutdownNow();
    }
}

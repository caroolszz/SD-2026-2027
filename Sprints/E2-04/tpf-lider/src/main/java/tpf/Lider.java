package tpf;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * O líder sem o Discord: junta o caminho de escrita local (E2-02) ao hub, ao registo de réplicas,
 * ao catálogo e à escrita replicada (E2-03). O {@link LeaderBot} e o {@link LiderConsola} só
 * traduzem comandos para estes métodos.
 *
 * <pre>
 *   Arquivo ──selou──► Replicador ──STORE──► PubSubHub ──► réplicas
 *                         ▲  │                   │
 *                         │  └─► Catalog         │ PUB;tpf-lider;… (com o id autenticado)
 *                         │      ReplicaRegistry ◄─ HB
 *                         └──────── ACK ─────────┘
 * </pre>
 *
 * <p><b>Threads do líder</b>
 * <ul>
 *   <li>JDA: comandos e mensagens do Discord (→ Arquivo, Catalog, ReplicaRegistry, PubSubHub)</li>
 *   <li>Java-WebSocket: uma thread de seleção e várias de trabalho (→ PubSubHub, ReplicaRegistry, Replicador)</li>
 *   <li>"selagem": temporizador do chunk aberto (→ Arquivo → Replicador)</li>
 *   <li>"replicacao": temporizadores de ACK_TIMEOUT_MS (→ Replicador)</li>
 *   <li>"heartbeat": atualiza VIVA/SUSPEITA/MORTA (→ ReplicaRegistry)</li>
 *   <li>"rajada": /rajada (→ Arquivo)</li>
 *   <li>E2-04 "reconciliador": rondas do {@link Reconciler} (→ Replicador → Catalog, ReplicaRegistry)</li>
 *   <li>E2-04 JDA / consola: /recuperar espera pelos DATA ({@link Recovery}, {@link Pedidos})</li>
 * </ul>
 *
 * <p>Ordem dos locks (nunca ao contrário): Arquivo → Replicador → {Catalog, ReplicaRegistry} → Eventos.
 * O Reconciler e o Recovery não têm lock próprio à volta destas chamadas; os desafios têm o seu
 * (Desafios), que não chama ninguém.
 */
public final class Lider implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Lider.class);

    private final Path pasta;
    private final Eventos eventos;
    private final ChavesReplicas chaves;
    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final Replicador replicador;
    private final PubSubHub hub;
    private final Arquivo arquivo;
    private final ScheduledExecutorService heartbeat;
    // E2-04
    private final ChunkCrypto crypto;
    private final Pedidos pedidos = new Pedidos();
    private final Desafios desafios;
    private final Recovery recovery;
    private final Reconciler reconciler;
    /** Versão do manifesto anunciada no último HB de cada réplica (5.º campo). */
    private final Map<String, Long> manifestoPorReplica = new ConcurrentHashMap<>();
    private volatile boolean fechado;

    /**
     * Abre a pasta do líder e arranca o hub no porto dado (0 = um porto livre qualquer).
     * Ordem: eventos → replicas.txt → catálogo → registo de réplicas → hub → replicador → Arquivo
     * (que pode selar logo no arranque e por isso precisa do replicador pronto) → hub à escuta.
     */
    public static Lider abrir(Path pasta, int porto) throws IOException, InterruptedException {
        return new Lider(pasta, porto);
    }

    private Lider(Path pasta, int porto) throws IOException, InterruptedException {
        this.pasta = pasta;
        Files.createDirectories(pasta);
        // E2-04: recuperação total quando o disco se perdeu e só ficaram master.key e replicas.txt.
        // (Exige também registos.log ausente: nunca se reescreve um registos.log que ainda existe.)
        boolean recuperacaoTotal = Files.exists(pasta.resolve(Wire.FICHEIRO_MASTER_KEY))
                && !Files.exists(pasta.resolve(Wire.FICHEIRO_CATALOGO))
                && !Files.exists(pasta.resolve(Wire.FICHEIRO_REGISTOS));
        this.eventos = new Eventos(pasta.resolve(Wire.FICHEIRO_EVENTOS));
        this.chaves = new ChavesReplicas(pasta.resolve(Wire.FICHEIRO_REPLICAS));
        this.crypto = new ChunkCrypto(MasterKey.carregarOuGerar(pasta.resolve(Wire.FICHEIRO_MASTER_KEY)).chave());
        this.catalog = new Catalog(pasta.resolve(Wire.FICHEIRO_CATALOGO), Wire.R, Wire.W_MIN);
        this.registry = new ReplicaRegistry(Wire.SUSPEITA_MS, Wire.MORTA_MS, eventos);
        this.hub = new PubSubHub(new InetSocketAddress(porto), chaves, eventos, Wire.TOKEN_VALIDADE_MS,
                new PubSubHub.Ouvinte() {
                    @Override public void mensagem(String id, String m) { mensagemDeReplica(id, m); }
                    @Override public void registada(String id) { registry.readmitir(id); }
                });
        this.replicador = new Replicador(catalog, registry, hub, eventos, Wire.ACK_TIMEOUT_MS, Wire.MAX_RONDAS);
        this.desafios = new Desafios(pasta.resolve(Wire.FICHEIRO_DESAFIOS));
        this.recovery = new Recovery(catalog, registry, hub, pedidos, eventos, crypto, Wire.ESPERA_MANIFESTO_MS);
        this.reconciler = new Reconciler(catalog, registry, replicador, hub, eventos, desafios, recovery, crypto,
                pasta.resolve(Wire.PASTA_SELADOS), pasta.resolve(Wire.FICHEIRO_VERSAO_MANIFESTO), id -> hub.ligada(id));

        this.heartbeat = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "heartbeat");
            t.setDaemon(true);
            return t;
        });
        long periodo = Math.max(100, Wire.PERIODO_HB_MS / 4);
        heartbeat.scheduleAtFixedRate(() -> registry.atualizarEstados(System.currentTimeMillis()),
                periodo, periodo, TimeUnit.MILLISECONDS);
        if (!Falhas.ativas().isEmpty()) eventos.registar("FALHA", "falhas injetadas ativas: " + Falhas.ativas());

        hub.iniciar();
        if (recuperacaoTotal) recuperarTudo();

        // O Arquivo só abre depois da recuperação: lê o registos.log e o selados/ que ela escreveu
        this.arquivo = new Arquivo(pasta, Wire.CHUNK_MAX_BYTES, Wire.PAD_BYTES, Wire.SELAGEM_MS, eventos,
                this::aoSelar);
        eventos.registar("CATALOGO", catalog.listar().size() + " chunks carregados; R=" + catalog.r()
                + " W_MIN=" + Wire.W_MIN + " ACK necessários=" + catalog.acksNecessarios());
        completarCatalogo();
        reconciler.iniciar(Wire.MORTA_MS);
    }

    /** E2-04: depois de selar, pré-calcula os desafios de posse (com os bytes ainda à mão) e segue para a escrita replicada. */
    private void aoSelar(Sealed s, long lsnDe, long lsnAte) {
        try {
            desafios.gerar(s.id(), s.ciphertext());
        } catch (IOException e) {
            eventos.registar("ERRO", "desafios.txt: " + e.getMessage());
        }
        replicador.novoChunk(s, lsnDe, lsnAte);
    }

    /**
     * Recuperação total (ficha, secção 7). Escreve selados/, registos.log, catalogo.txt e
     * desafios.txt; a seguir o Arquivo abre normalmente e retoma no LSN seguinte.
     */
    private void recuperarTudo() throws IOException, InterruptedException {
        List<String> registadas = chaves.ids();
        Recovery.Total t = recovery.recuperarTudo(() -> {
            int n = 0;
            for (String id : registadas) if (hub.ligada(id)) n++;
            return n;
        }, registadas.size(), reconciler);
        if (t == null) return;   // nenhum manifesto autenticou: arranque como um líder novo

        long ultimo = t.registos().isEmpty() ? 0 : t.registos().get(t.registos().size() - 1).lsn();
        Path selados = pasta.resolve(Wire.PASTA_SELADOS);
        Files.createDirectories(selados);
        for (Recovery.Aberto a : t.chunks()) {
            long fim = a.registos().get(a.registos().size() - 1).lsn();
            if (fim > ultimo) continue;   // depois de uma falha na sequência: não entra
            a.sealed().gravar(selados);   // para o Arquivo não voltar a selar estes registos
            desafios.gerar(a.sealed().id(), a.sealed().ciphertext());
        }
        StringBuilder sb = new StringBuilder();
        for (Registo r : t.registos()) sb.append(r.paraLinha()).append('\n');
        Ficheiros.gravarAtomico(pasta.resolve(Wire.FICHEIRO_REGISTOS), sb.toString());
        catalog.gravarAtomico();
        reconciler.continuarVersao(t.versaoManifesto());
        long de = t.registos().isEmpty() ? 0 : t.registos().get(0).lsn();
        eventos.registarCampos("RECUPERADO", de, ultimo, t.registos().size());
    }

    /**
     * Arranque: os chunks de selados/ que não estão no catálogo (selados no E2-02, ou o líder parou
     * entre gravar o chunk e o catálogo) entram como SELADO e seguem o caminho de escrita replicada.
     * Espera MORTA_MS para as réplicas terem tempo de voltar a ligar e mandar o 1.º HB.
     * Os chunks que já estão no catálogo com menos de R cópias são reparados pelo Reconciler (E2-04).
     */
    private void completarCatalogo() throws IOException {
        List<String> novos = new ArrayList<>();
        for (String id : arquivo.chunksSelados()) {
            if (catalog.contem(id)) continue;
            try {
                long[] lsn = arquivo.intervaloLsn(id);
                long tamanho = Files.size(arquivo.pastaSelados().resolve(id + Sealed.EXT_BIN));
                catalog.adicionar(EntradaCatalogo.nova(id, lsn[0], lsn[1], tamanho));
                desafios.gerar(id, Files.readAllBytes(arquivo.pastaSelados().resolve(id + Sealed.EXT_BIN)));
                novos.add(id);
            } catch (GeneralSecurityException | RuntimeException e) {
                eventos.registar("CHUNK_INVALIDO", id + " não entra no catálogo: " + e.getMessage());
            }
        }
        if (novos.isEmpty()) return;
        eventos.registar("CATALOGO", novos.size() + " chunks de selados/ acrescentados; STORE daqui a "
                + Wire.MORTA_MS + " ms");
        heartbeat.schedule(() -> {
            for (String id : novos) {
                try {
                    replicador.retomar(arquivo.pastaSelados(), id);
                } catch (IOException | RuntimeException e) {
                    eventos.registar("ERRO", "retomar " + id + ": " + e.getMessage());
                }
            }
        }, Wire.MORTA_MS, TimeUnit.MILLISECONDS);
    }

    // ------------------------------------------------------------------
    // Mensagens das réplicas (tpf-lider), nas threads do WebSocket
    // ------------------------------------------------------------------

    /**
     * Mensagens em tpf-lider, com o id AUTENTICADO da ligação que as enviou. Em todas as que trazem
     * o campo &lt;replica&gt;, ele tem de coincidir com esse id (como no ACK da E2-03).
     */
    void mensagemDeReplica(String idAutenticado, String mensagem) {
        String tipo = mensagem.contains(";") ? mensagem.substring(0, mensagem.indexOf(';')) : mensagem;
        try {
            switch (tipo) {
                case "HB" -> {
                    // HB;<id>;<usados>;<quota>[;<versaoManifesto>]   (E2-04 acrescenta o 5.º campo)
                    String[] p = mensagem.split(";", -1);
                    if ((p.length != 4 && p.length != 5) || !p[1].equals(idAutenticado)) {
                        eventos.registar("ERRO", "HB inválido de " + idAutenticado + ": " + mensagem);
                        return;
                    }
                    registry.onHeartbeat(idAutenticado, Long.parseLong(p[2]), Long.parseLong(p[3]),
                            System.currentTimeMillis());
                    if (p.length == 5) manifestoPorReplica.put(idAutenticado, Long.parseLong(p[4]));
                }
                case "INVENTARIO" -> {
                    Wire.Inventario inv = Wire.Inventario.decode(mensagem);
                    if (!inv.replica().equals(idAutenticado)) { rejeitar(idAutenticado, mensagem); return; }
                    // resposta a um INVENTARIO? da recuperação total → quem espera; senão → reconciliador
                    if (!pedidos.entregar(inv.pedido(), idAutenticado, inv)) {
                        reconciler.onInventario(idAutenticado, inv.chunkIds());
                    }
                }
                case "ACK" -> replicador.onAck(idAutenticado, mensagem);
                case "DATA" -> {
                    Wire.Data d = Wire.Data.decode(mensagem);
                    if (!d.replica().equals(idAutenticado)) { rejeitar(idAutenticado, mensagem); return; }
                    pedidos.entregar(d.pedido(), idAutenticado, d);   // pedido já fechado → descartado
                }
                case "MANIFESTO" -> recovery.manifestoRecebido(idAutenticado, Wire.Manifesto.decode(mensagem));
                case "POSSE" -> {
                    Wire.Posse p = Wire.Posse.decode(mensagem);
                    if (!p.replica().equals(idAutenticado)) { rejeitar(idAutenticado, mensagem); return; }
                    reconciler.onPosse(idAutenticado, p);
                }
                default -> eventos.registar("ERRO", "mensagem desconhecida de " + idAutenticado + ": " + tipo);
            }
        } catch (IllegalArgumentException e) {   // inclui NumberFormatException
            eventos.registar("ERRO", tipo + " inválido de " + idAutenticado + ": " + e.getMessage());
        }
    }

    private void rejeitar(String idAutenticado, String mensagem) {
        String inicio = mensagem.length() > 60 ? mensagem.substring(0, 60) + "…" : mensagem;
        eventos.registar("REJEITADO", "campo <replica> ≠ id autenticado " + idAutenticado + ": " + inicio);
    }

    // ------------------------------------------------------------------
    // Comandos
    // ------------------------------------------------------------------

    public Registo registar(String autor, String canal, String texto) throws IOException {
        return arquivo.registar(autor, canal, texto);
    }

    public Arquivo arquivo() { return arquivo; }

    /** /recuperar: só a partir das réplicas (não lê selados/ nem registos.log). */
    public Recovery.Resultado recuperar(long de, long ate) throws InterruptedException {
        return recovery.recuperarDetalhado(de, ate);
    }

    /** /config r: o reconciliador converge para o novo R nas rondas seguintes (repara ou remove). */
    public void configR(int n) {
        int antes = catalog.r();
        catalog.definirR(n);
        eventos.registar("CONFIG", "R " + antes + " -> " + n);
    }

    public Reconciler reconciler() { return reconciler; }

    public Catalog catalog() { return catalog; }

    public ReplicaRegistry registry() { return registry; }

    public PubSubHub hub() { return hub; }

    /** /replica-token. */
    public String gerarToken() {
        return hub.gerarToken();
    }

    /**
     * /replica-remover: revoga a chave, desliga-a e exclui-a da colocação.
     * As cópias que tinha deixam de contar (a réplica nunca mais manda HB → MORTA) e o Reconciler repõe-nas.
     */
    public boolean removerReplica(String id) throws IOException {
        boolean registada = hub.revogar(id);
        boolean conhecida = registry.remover(id);
        return registada || conhecida;
    }

    /** Texto de /estado: por réplica e no total. */
    public String estado() {
        int r = catalog.r();
        List<EntradaCatalogo> entradas = catalog.listar();
        Map<String, Integer> porReplica = new TreeMap<>();
        int selado = 0, duravel = 0, sub = 0;
        for (EntradaCatalogo e : entradas) {
            if (e.estado() == EntradaCatalogo.Estado.DURAVEL) duravel++;
            else selado++;
            if (e.subreplicado(r)) sub++;
            for (String id : e.replicas()) porReplica.merge(id, 1, Integer::sum);
        }

        StringBuilder sb = new StringBuilder();
        sb.append("**Réplicas** (R=").append(r).append(", DURAVEL com ≥ ")
                .append(catalog.acksNecessarios()).append(" ACK)\n");
        Set<String> vistas = new HashSet<>();
        for (ReplicaRegistry.InfoReplica i : registry.listar()) {
            vistas.add(i.id());
            sb.append("• `").append(i.id()).append("` ").append(i.estado())
                    .append(" — ").append(mb(i.usados())).append(" / ").append(mb(i.quota()));
            if (i.reservados() > 0) sb.append(" (+").append(mb(i.reservados())).append(" reservados)");
            sb.append(" — ").append(porReplica.getOrDefault(i.id(), 0)).append(" chunks")
                    .append(hub.ligada(i.id()) ? "" : " — desligada").append('\n');
        }
        List<String> semHb = new ArrayList<>();
        for (String id : chaves.ids()) if (!vistas.contains(id)) semHb.add(id);
        if (!semHb.isEmpty()) sb.append("Registadas sem heartbeat: ").append(String.join(", ", semHb)).append('\n');
        if (vistas.isEmpty() && semHb.isEmpty()) sb.append("(nenhuma)\n");

        sb.append("**Chunks**: ").append(entradas.size()).append(" no catálogo — SELADO ").append(selado)
                .append(" · DURAVEL ").append(duravel).append(" · subreplicados ").append(sub).append('\n');
        // E2-04: manifesto, distribuição das cópias (só réplicas não MORTA) e reparações
        int menos = 0, exato = 0, mais = 0;
        for (EntradaCatalogo e : entradas) {
            int n = catalog.copiasNaoMortas(e.chunkId(), registry).size();
            if (n < r) menos++;
            else if (n == r) exato++;
            else mais++;
        }
        int emCurso = 0;
        for (EntradaCatalogo e : entradas) if (replicador.emCurso(e.chunkId())) emCurso++;
        sb.append("Cópias: < R ").append(menos).append(" · = R ").append(exato).append(" · > R ").append(mais)
                .append(" — reparações em curso ").append(emCurso)
                .append(" (última ronda: ").append(reconciler.reparacoesUltimaRonda()).append(")\n");
        sb.append("Manifesto: v").append(reconciler.versaoManifesto());
        if (!manifestoPorReplica.isEmpty()) sb.append(" — nas réplicas ").append(new TreeMap<>(manifestoPorReplica));
        sb.append(" · desafios por usar ").append(desafios.restantes()).append('\n');
        sb.append("Último LSN: ").append(arquivo.ultimoLsn());
        String texto = sb.toString();
        return texto.length() > 1900 ? texto.substring(0, 1900) + "\n…" : texto;   // limite do Discord: 2000
    }

    private static String mb(long bytes) {
        return String.format(Locale.ROOT, "%.2f MB", bytes / (1024.0 * 1024.0));
    }

    // ------------------------------------------------------------------

    @Override
    public void close() {
        if (fechado) return;
        fechado = true;
        arquivo.close();   // sela o chunk aberto (o STORE ainda sai, mas os ACK podem já não chegar)
        heartbeat.shutdownNow();
        reconciler.close();
        replicador.close();
        try {
            hub.stop(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("Líder parado.");
    }
}

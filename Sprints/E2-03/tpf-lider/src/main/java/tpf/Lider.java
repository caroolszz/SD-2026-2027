package tpf;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.HashSet;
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
 * </ul>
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
        this.eventos = new Eventos(pasta.resolve(Wire.FICHEIRO_EVENTOS));
        this.chaves = new ChavesReplicas(pasta.resolve(Wire.FICHEIRO_REPLICAS));
        this.catalog = new Catalog(pasta.resolve(Wire.FICHEIRO_CATALOGO), Wire.R, Wire.W_MIN);
        this.registry = new ReplicaRegistry(Wire.SUSPEITA_MS, Wire.MORTA_MS, eventos);
        this.hub = new PubSubHub(new InetSocketAddress(porto), chaves, eventos, Wire.TOKEN_VALIDADE_MS,
                new PubSubHub.Ouvinte() {
                    @Override public void mensagem(String id, String m) { mensagemDeReplica(id, m); }
                    @Override public void registada(String id) { registry.readmitir(id); }
                });
        this.replicador = new Replicador(catalog, registry, hub, eventos, Wire.ACK_TIMEOUT_MS, Wire.MAX_RONDAS);
        this.arquivo = new Arquivo(pasta, Wire.CHUNK_MAX_BYTES, Wire.PAD_BYTES, Wire.SELAGEM_MS, eventos,
                replicador::novoChunk);

        this.heartbeat = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "heartbeat");
            t.setDaemon(true);
            return t;
        });
        long periodo = Math.max(100, Wire.PERIODO_HB_MS / 4);
        heartbeat.scheduleAtFixedRate(() -> registry.atualizarEstados(System.currentTimeMillis()),
                periodo, periodo, TimeUnit.MILLISECONDS);

        hub.iniciar();
        eventos.registar("CATALOGO", catalog.listar().size() + " chunks carregados; R=" + Wire.R
                + " W_MIN=" + Wire.W_MIN + " ACK necessários=" + catalog.acksNecessarios());
        completarCatalogo();
    }

    /**
     * Arranque: os chunks de selados/ que não estão no catálogo (selados no E2-02, ou o líder parou
     * entre gravar o chunk e o catálogo) entram como SELADO e seguem o caminho de escrita replicada.
     * Espera MORTA_MS para as réplicas terem tempo de voltar a ligar e mandar o 1.º HB.
     * Os chunks que já estão no catálogo com menos de R cópias ficam para a reconciliação (próximo sprint).
     */
    private void completarCatalogo() throws IOException {
        List<String> novos = new ArrayList<>();
        for (String id : arquivo.chunksSelados()) {
            if (catalog.contem(id)) continue;
            try {
                long[] lsn = arquivo.intervaloLsn(id);
                long tamanho = Files.size(arquivo.pastaSelados().resolve(id + Sealed.EXT_BIN));
                catalog.adicionar(EntradaCatalogo.nova(id, lsn[0], lsn[1], tamanho));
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

    /** {@code HB}, {@code INVENTARIO} e {@code ACK}, com o id autenticado da ligação que os enviou. */
    void mensagemDeReplica(String idAutenticado, String mensagem) {
        String tipo = mensagem.contains(";") ? mensagem.substring(0, mensagem.indexOf(';')) : mensagem;
        switch (tipo) {
            case "HB" -> {
                // HB;<id>;<usados>;<quota>
                String[] p = mensagem.split(";", -1);
                if (p.length != 4 || !p[1].equals(idAutenticado)) {
                    eventos.registar("ERRO", "HB inválido de " + idAutenticado + ": " + mensagem);
                    return;
                }
                try {
                    registry.onHeartbeat(idAutenticado, Long.parseLong(p[2]), Long.parseLong(p[3]),
                            System.currentTimeMillis());
                } catch (NumberFormatException e) {
                    eventos.registar("ERRO", "HB inválido de " + idAutenticado + ": " + mensagem);
                }
            }
            case "INVENTARIO" -> {
                // INVENTARIO;<id>;<chunkId1>,<chunkId2>,...
                String[] p = mensagem.split(";", -1);
                if (p.length != 3 || !p[1].equals(idAutenticado)) {
                    eventos.registar("ERRO", "INVENTARIO inválido de " + idAutenticado);
                    return;
                }
                Set<String> tem = new HashSet<>();
                for (String c : p[2].split(",")) if (!c.isBlank()) tem.add(c);
                int noCatalogo = 0, emFalta = 0;
                for (EntradaCatalogo e : catalog.listar()) {
                    if (e.replicas().contains(idAutenticado)) {
                        if (tem.contains(e.chunkId())) noCatalogo++;
                        else emFalta++;
                    }
                }
                // Só se regista a diferença; repará-la é a reconciliação do próximo sprint
                eventos.registar("INVENTARIO", idAutenticado + " " + tem.size() + " chunks; confirmados no catálogo="
                        + noCatalogo + " em falta na réplica=" + emFalta
                        + " a mais na réplica=" + (tem.size() - noCatalogo));
            }
            case "ACK" -> replicador.onAck(idAutenticado, mensagem);
            default -> eventos.registar("ERRO", "mensagem desconhecida de " + idAutenticado + ": " + tipo);
        }
    }

    // ------------------------------------------------------------------
    // Comandos
    // ------------------------------------------------------------------

    public Registo registar(String autor, String canal, String texto) throws IOException {
        return arquivo.registar(autor, canal, texto);
    }

    public Arquivo arquivo() { return arquivo; }

    public Catalog catalog() { return catalog; }

    public ReplicaRegistry registry() { return registry; }

    public PubSubHub hub() { return hub; }

    /** /replica-token. */
    public String gerarToken() {
        return hub.gerarToken();
    }

    /**
     * /replica-remover: revoga a chave, desliga-a e exclui-a da colocação.
     * As cópias que tinha ficam no catálogo; são tratadas no próximo sprint (reconciliação).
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
        replicador.close();
        try {
            hub.stop(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("Líder parado.");
    }
}

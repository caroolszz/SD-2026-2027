package tpf;

import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Recuperação a partir das réplicas (E2-04).
 *
 * <ul>
 *   <li>{@link #recuperar} (parcial, /recuperar): o líder está a funcionar. Lê um intervalo de LSN
 *       pedindo os chunks às réplicas. NÃO lê selados/ nem registos.log.</li>
 *   <li>{@link #recuperarTudo} (total): o disco do líder perdeu-se. Com master.key e replicas.txt
 *       reconstrói o catálogo a partir dos manifestos e inventários, e os registos a partir dos chunks.</li>
 * </ul>
 *
 * <p>Em ambos, cada chunk é verificado pela ordem: SHA-256(dados) = chunkId ANTES de decifrar, e só
 * depois ChunkCrypto.open (versão da chave, aad, tag GCM). A réplica nunca decifra nada.
 *
 * <p>Threads: quem chama espera pelas respostas numa fila ({@link Pedidos}); as threads do hub só
 * entregam. Nenhum lock é segurado enquanto se espera.
 */
public final class Recovery {

    /** Um chunk obtido de uma réplica, com o hash já verificado. */
    record Obtido(String replica, Sealed sealed) {}

    /** Resultado detalhado de /recuperar. */
    public record Resultado(List<Registo> registos, Map<String, String> replicaPorChunk,
                            List<String> falhasIntegridade, List<String> lsnEmFalta) {}

    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final Publicador hub;
    private final Pedidos pedidos;
    private final Eventos eventos;
    private final ChunkCrypto crypto;
    private final long esperaMs;

    /** Manifestos recebidos durante a recuperação total (null fora dela). */
    private volatile BlockingQueue<Pedidos.Resposta> manifestos;

    public Recovery(Catalog catalog, ReplicaRegistry registry, Publicador hub, Pedidos pedidos, Eventos eventos,
                    ChunkCrypto crypto, long esperaMs) {
        this.catalog = catalog;
        this.registry = registry;
        this.hub = hub;
        this.pedidos = pedidos;
        this.eventos = eventos;
        this.crypto = crypto;
        this.esperaMs = esperaMs;
    }

    // ------------------------------------------------------------------
    // Recuperação parcial
    // ------------------------------------------------------------------

    /** A assinatura da ficha: os registos do intervalo, ordenados por LSN. */
    public List<Registo> recuperar(long lsnDe, long lsnAte) throws InterruptedException {
        return recuperarDetalhado(lsnDe, lsnAte).registos();
    }

    public Resultado recuperarDetalhado(long lsnDe, long lsnAte) throws InterruptedException {
        List<Registo> regs = new ArrayList<>();
        Map<String, String> usadas = new LinkedHashMap<>();
        List<String> integridade = new ArrayList<>();
        List<String> emFalta = new ArrayList<>();
        for (EntradaCatalogo e : catalog.chunksEntre(lsnDe, lsnAte)) {
            Aberto a = pedirChunk(e.chunkId(), integridade);
            if (a == null) {
                long de = Math.max(lsnDe, e.lsnDe()), ate = Math.min(lsnAte, e.lsnAte());
                emFalta.add(de == ate ? Long.toString(de) : de + "-" + ate);
                eventos.registar("ERRO", "recuperar: nenhuma cópia válida de " + e.chunkId() + " (LSN " + de + "-" + ate + ")");
                continue;
            }
            usadas.put(e.chunkId(), a.replica());
            for (Registo r : a.registos()) if (r.lsn() >= lsnDe && r.lsn() <= lsnAte) regs.add(r);
        }
        regs.sort(Comparator.comparingLong(Registo::lsn));
        return new Resultado(regs, usadas, integridade, emFalta);
    }

    /** Um chunk decifrado e desserializado, e a réplica de onde veio. */
    record Aberto(String replica, Sealed sealed, List<Registo> registos) {}

    /**
     * Pede o chunk às réplicas não MORTA que o têm, pela ordem do atraso médio dos seus heartbeats:
     * FETCH à primeira, espera DATA até ACK_TIMEOUT_MS. Hash errado ou GCM inválido → INTEGRIDADE
     * e passa à seguinte; sem resposta → passa à seguinte sem registar INTEGRIDADE.
     */
    Aberto pedirChunk(String chunkId, List<String> integridade) throws InterruptedException {
        for (String replica : ordenarPorAtraso(catalog.copiasNaoMortas(chunkId, registry))) {
            Sealed s = fetch(replica, chunkId);
            if (s == null) continue;
            if (!ChunkCrypto.sha256Hex(s.ciphertext()).equals(chunkId)) {   // (1) hash ANTES de decifrar
                integridadeFalhou(chunkId, replica, "hash", integridade);
                continue;
            }
            try {
                byte[] texto = crypto.open(s);                              // (2) versão, aad, tag GCM
                return new Aberto(replica, s, Chunk.desserializar(texto));
            } catch (GeneralSecurityException | RuntimeException ex) {
                integridadeFalhou(chunkId, replica, "gcm", integridade);
            }
        }
        return null;
    }

    /** Para o reconciliador: obter os bytes de uma réplica viva, com o hash verificado (sem decifrar). */
    Obtido obterBytes(String chunkId) {
        try {
            for (String replica : ordenarPorAtraso(catalog.copiasNaoMortas(chunkId, registry))) {
                Sealed s = fetch(replica, chunkId);
                if (s == null) continue;
                if (ChunkCrypto.sha256Hex(s.ciphertext()).equals(chunkId)) return new Obtido(replica, s);
                integridadeFalhou(chunkId, replica, "hash", null);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return null;
    }

    private void integridadeFalhou(String chunkId, String replica, String motivo, List<String> lista) {
        eventos.registarCampos("INTEGRIDADE", chunkId, replica);   // formato da ficha: só chunkId e réplica
        if (lista != null) lista.add(chunkId.substring(0, 12) + "… em " + replica + " (" + motivo + ")");
    }

    private List<String> ordenarPorAtraso(List<String> replicas) {
        List<String> l = new ArrayList<>(replicas);
        l.sort(Comparator.comparingDouble((String id) -> {
            ReplicaRegistry.InfoReplica i = registry.info(id);
            return i == null ? Double.MAX_VALUE : i.atrasoHbMs();
        }).thenComparing(id -> id));
        return l;
    }

    /** FETCH;&lt;pedido&gt;;&lt;chunkId&gt; e espera pelo DATA dessa réplica. */
    private Sealed fetch(String replica, String chunkId) throws InterruptedException {
        String pedido = pedidos.abrir();
        try {
            hub.publish(Wire.topicoReplica(replica), new Wire.Fetch(pedido, chunkId).encode());
            long fim = System.currentTimeMillis() + Wire.ACK_TIMEOUT_MS;
            while (true) {
                long falta = fim - System.currentTimeMillis();
                if (falta <= 0) return null;
                Pedidos.Resposta r = pedidos.esperar(pedido, falta);
                if (r == null) return null;
                if (r.mensagem() instanceof Wire.Data d && r.replica().equals(replica) && d.chunkId().equals(chunkId)) {
                    try {
                        return d.paraSealed();
                    } catch (IllegalArgumentException mal) {   // Base64 inválido conta como falha de integridade
                        return new Sealed(chunkId, d.versaoChave(), new byte[0], new byte[0], new byte[0]);
                    }
                }
            }
        } finally {
            pedidos.fechar(pedido);
        }
    }

    // ------------------------------------------------------------------
    // Recuperação total
    // ------------------------------------------------------------------

    /** Thread do hub: um MANIFESTO enviado por uma réplica (só é guardado durante a recuperação total). */
    void manifestoRecebido(String replica, Wire.Manifesto m) {
        BlockingQueue<Pedidos.Resposta> q = manifestos;
        if (q != null) q.offer(new Pedidos.Resposta(replica, m));
    }

    /** O que a recuperação total produziu, para o Lider gravar e arrancar. */
    record Total(long versaoManifesto, List<Registo> registos, List<Aberto> chunks) {}

    /**
     * Passos da ficha (secção 7). Devolve null se nenhum manifesto autenticar (arranque normal).
     *
     * @param ligadas  quantas réplicas de replicas.txt estão ligadas (para esperar por elas)
     * @param reconciler para aplicar onInventario a cada resposta
     */
    Total recuperarTudo(java.util.function.IntSupplier ligadas, int registadas, Reconciler reconciler)
            throws InterruptedException {
        eventos.registar("RECUPERACAO", "início: master.key presente, catalogo.txt ausente");
        // 1. Aceitar as ligações das réplicas de replicas.txt (autenticação da E2-03)
        long limite = System.currentTimeMillis() + esperaMs;
        while (ligadas.getAsInt() < registadas && System.currentTimeMillis() < limite) Thread.sleep(200);
        eventos.registar("RECUPERACAO", ligadas.getAsInt() + "/" + registadas + " réplicas ligadas");

        // 2. MANIFESTO? em tpf-ctl; recolher durante ESPERA_MANIFESTO_MS. Repete o pedido a cada 2 s
        //    para apanhar as réplicas que ainda estão a religar (backoff).
        manifestos = new LinkedBlockingQueue<>();
        Map<String, Wire.Manifesto> recebidos = new LinkedHashMap<>();   // por ordem de chegada
        long fim = System.currentTimeMillis() + esperaMs, proximo = 0;
        while (System.currentTimeMillis() < fim) {
            if (System.currentTimeMillis() >= proximo) {
                hub.publish(Wire.TOPICO_CTL, new Wire.PedidoManifesto(pedidos.abrir()).encode());
                proximo = System.currentTimeMillis() + 2000;
            }
            Pedidos.Resposta r = manifestos.poll(200, TimeUnit.MILLISECONDS);
            if (r != null) recebidos.putIfAbsent(r.replica() + "#" + ((Wire.Manifesto) r.mensagem()).versao(),
                    (Wire.Manifesto) r.mensagem());
        }
        manifestos = null;

        // 3. Abrir cada um com a master key; aceitar a versão mais alta que autentica
        Catalog.Recuperado escolhido = null;
        long versaoEscolhida = -1;
        String deQuem = null;
        for (Map.Entry<String, Wire.Manifesto> en : recebidos.entrySet()) {
            String replica = en.getKey().substring(0, en.getKey().indexOf('#'));
            Wire.Manifesto m = en.getValue();
            try {
                Catalog.Recuperado rec = Reconciler.abrirManifesto(crypto, m);
                eventos.registarCampos("MANIFESTO-RECEBIDO", replica, "v" + m.versao(), "autentica");
                boolean melhor = Falhas.PRIMEIRO_MANIFESTO ? escolhido == null : m.versao() > versaoEscolhida;
                if (melhor) {
                    escolhido = rec;
                    versaoEscolhida = m.versao();
                    deQuem = replica;
                }
            } catch (GeneralSecurityException | RuntimeException ex) {
                eventos.registarCampos("MANIFESTO-RECEBIDO", replica, "v" + m.versao(), "rejeitado: " + ex.getMessage());
            }
        }
        if (escolhido == null) {
            eventos.registar("ERRO", "recuperação total: nenhum manifesto autenticou (" + recebidos.size() + " recebidos)");
            return null;
        }
        eventos.registarCampos("MANIFESTO-ESCOLHIDO", "v" + versaoEscolhida, deQuem,
                escolhido.entradas().size() + " chunks" + (Falhas.PRIMEIRO_MANIFESTO ? " (falha 5: o primeiro)" : ""));

        // 4. Reconstruir o catálogo (ainda sem gravar) e aplicar os inventários
        catalog.carregarRecuperado(escolhido);
        String pedido = pedidos.abrir();
        try {
            hub.publish(Wire.TOPICO_CTL, new Wire.PedidoInventario(pedido).encode());
            long fimInv = System.currentTimeMillis() + Wire.ACK_TIMEOUT_MS;
            while (true) {
                long falta = fimInv - System.currentTimeMillis();
                if (falta <= 0) break;
                Pedidos.Resposta r = pedidos.esperar(pedido, falta);
                if (r == null) break;
                if (r.mensagem() instanceof Wire.Inventario inv) reconciler.aplicarInventario(r.replica(), inv.chunkIds());
            }
        } finally {
            pedidos.fechar(pedido);
        }

        // 5. Obter todos os chunks do catálogo
        List<Registo> regs = new ArrayList<>();
        List<Aberto> chunks = new ArrayList<>();
        List<String> integridade = new ArrayList<>();
        for (EntradaCatalogo e : catalog.listar()) {
            Aberto a = pedirChunk(e.chunkId(), integridade);
            if (a == null) {
                eventos.registar("ERRO", "recuperação total: chunk " + e.chunkId() + " (LSN " + e.lsnDe() + "-"
                        + e.lsnAte() + ", " + e.estado() + ") sem cópia válida");
                continue;
            }
            chunks.add(a);
            regs.addAll(a.registos());
        }
        // 6. Só a sequência contínua a partir de 1 pode ir para registos.log
        TreeMap<Long, Registo> porLsn = new TreeMap<>();
        for (Registo r : regs) porLsn.put(r.lsn(), r);
        List<Registo> seguidos = new ArrayList<>();
        long esperado = 1;
        for (Registo r : porLsn.values()) {
            if (r.lsn() != esperado) break;
            seguidos.add(r);
            esperado++;
        }
        if (seguidos.size() < porLsn.size()) {
            eventos.registar("ERRO", "recuperação total: falha na sequência de LSN em " + esperado
                    + "; registos a partir daí não entram em registos.log");
        }
        return new Total(versaoEscolhida, seguidos, chunks);
    }

}

package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * E2-04: mensagens novas, manifesto, desafios de posse, reconciliador e recuperação parcial, com um
 * hub falso que faz de réplicas (guarda os chunks por réplica e responde a FETCH e POSSE?).
 */
class ReconciliacaoTest {

    private static final long QUOTA = 10_000_000;
    private static final long SUSPEITA = 1_000, MORTA = 2_000;

    @TempDir
    Path pasta;

    private final ChunkCrypto crypto = new ChunkCrypto(new byte[32]);
    private final List<String> enviadas = Collections.synchronizedList(new ArrayList<>());
    /** Réplica → chunkId → bytes do .bin que "tem" (podem estar adulterados). */
    private final Map<String, Map<String, Sealed>> discos = new HashMap<>();

    private Eventos ev;
    private Catalog catalog;
    private ReplicaRegistry registry;
    private Replicador rep;
    private Pedidos pedidos;
    private Recovery recovery;
    private Reconciler rec;
    private Desafios desafios;
    private Path selados;

    private void montar(long t0, String... replicas) throws Exception {
        ev = new Eventos(pasta.resolve("eventos.txt"));
        catalog = new Catalog(pasta.resolve(Wire.FICHEIRO_CATALOGO), 3, 2);
        registry = new ReplicaRegistry(SUSPEITA, MORTA, ev);
        for (String r : replicas) {
            registry.onHeartbeat(r, 0, QUOTA, t0);
            discos.put(r, new HashMap<>());
        }
        pedidos = new Pedidos();
        Publicador falso = this::publicar;
        rep = new Replicador(catalog, registry, falso, ev, 300, 1);
        recovery = new Recovery(catalog, registry, falso, pedidos, ev, crypto, 500);
        desafios = new Desafios(pasta.resolve(Wire.FICHEIRO_DESAFIOS));
        selados = pasta.resolve("selados");
        Files.createDirectories(selados);
        rec = new Reconciler(catalog, registry, rep, falso, ev, desafios, recovery, crypto, selados,
                pasta.resolve(Wire.FICHEIRO_VERSAO_MANIFESTO), id -> true);
    }

    /** O hub falso: regista a mensagem e responde como responderia uma réplica honesta com o "disco" dela. */
    private int publicar(String topico, String msg) {
        enviadas.add(topico + " " + msg.substring(0, Math.min(msg.length(), 120)));
        if (!topico.startsWith(Wire.PREFIXO_TOPICO_REPLICA)) return 0;
        String r = topico.substring(Wire.PREFIXO_TOPICO_REPLICA.length());
        Map<String, Sealed> disco = discos.get(r);
        if (disco == null) return 0;
        if (msg.startsWith("FETCH;")) {
            Wire.Fetch f = Wire.Fetch.decode(msg);
            Sealed s = disco.get(f.chunkId());
            if (s != null) {
                Base64.Encoder b = Base64.getEncoder();
                pedidos.entregar(f.pedido(), r, new Wire.Data(r, f.pedido(), f.chunkId(), s.keyVersion(),
                        b.encodeToString(s.salt()), b.encodeToString(s.nonce()), b.encodeToString(s.ciphertext())));
            }
        } else if (msg.startsWith("POSSE?;")) {
            Wire.PedidoPosse p = Wire.PedidoPosse.decode(msg);
            Sealed s = disco.get(p.chunkId());
            if (s != null) {
                String h = Desafios.resposta(Base64.getDecoder().decode(p.nonce()), s.ciphertext(), p.inicio(), p.comprimento());
                rec.onPosse(r, new Wire.Posse(r, p.pedido(), h));
            }
        } else if (msg.startsWith("DELETE;")) {
            disco.remove(Wire.Delete.decode(msg).chunkId());
        }
        return 1;
    }

    @AfterEach
    void fechar() {
        if (rec != null) rec.close();
        if (rep != null) rep.close();
    }

    private String eventos() throws Exception {
        return Files.readString(pasta.resolve("eventos.txt"), StandardCharsets.UTF_8);
    }

    /** Um chunk selado com os registos de..ate, gravado em selados/, no catálogo e nos "discos" dados. */
    private Sealed chunk(long de, long ate, String... copias) throws Exception {
        List<Registo> rs = new ArrayList<>();
        for (long l = de; l <= ate; l++) rs.add(new Registo(l, Instant.EPOCH, "a", "arquivo", "texto número " + l));
        Sealed s = crypto.seal(Chunk.serializar(rs, 4096));
        s.gravar(selados);
        catalog.adicionar(EntradaCatalogo.nova(s.id(), de, ate, s.ciphertext().length));
        for (String c : copias) {
            catalog.adicionarReplica(s.id(), c);
            discos.get(c).put(s.id(), s);
        }
        desafios.gerar(s.id(), s.ciphertext());
        return s;
    }

    // ------------------------------------------------------------------

    @Test
    void mensagensNovasFazemIdaEVolta() {
        String id = "a".repeat(64);
        assertEquals("FETCH;p1;" + id, new Wire.Fetch("p1", id).encode());
        assertEquals(new Wire.Fetch("p1", id), Wire.Fetch.decode("FETCH;p1;" + id));
        Wire.Data d = new Wire.Data("r1", "p1", id, 1, "c2FsdA==", "bm9uY2U=", "ZGFkb3M=");
        assertEquals(d, Wire.Data.decode(d.encode()));
        assertEquals(new Wire.Delete(id), Wire.Delete.decode("DELETE;" + id));
        Wire.Manifesto m = new Wire.Manifesto(7, id, 1, "c2FsdA==", "bm9uY2U=", "ZGFkb3M=");
        assertEquals(m, Wire.Manifesto.decode(m.encode()));
        assertEquals("MANIFESTO?;p2", new Wire.PedidoManifesto("p2").encode());
        assertEquals("INVENTARIO?;p3", new Wire.PedidoInventario("p3").encode());
        Wire.Inventario inv = new Wire.Inventario("r2", "p3", List.of(id, "b".repeat(64)));
        assertEquals("INVENTARIO;r2;p3;2;" + id + "," + "b".repeat(64), inv.encode());
        assertEquals(inv, Wire.Inventario.decode(inv.encode()));
        assertEquals(List.of(), Wire.Inventario.decode("INVENTARIO;r2;0;0;").chunkIds());
        assertThrows(IllegalArgumentException.class, () -> Wire.Inventario.decode("INVENTARIO;r2;0;3;" + id));
        Wire.PedidoPosse pp = new Wire.PedidoPosse("p4", id, 100, 1024, "bm9uY2U=");
        assertEquals(pp, Wire.PedidoPosse.decode(pp.encode()));
        assertEquals(new Wire.Posse("r3", "p4", "ff"), Wire.Posse.decode("POSSE;r3;p4;ff"));
        assertThrows(IllegalArgumentException.class, () -> Wire.Fetch.decode("FETCH;so-um-campo"));
    }

    @Test
    void manifestoAutenticaETemAVersaoLaDentro() throws Exception {
        montar(System.currentTimeMillis(), "A", "B", "C");
        chunk(1, 5, "A", "B", "C");
        rec.publicarManifesto(true);
        assertEquals(1, rec.versaoManifesto());
        String msg = enviadas.stream().filter(e -> e.contains("MANIFESTO;")).findFirst().orElseThrow();
        assertTrue(msg.startsWith("tpf-r-"));
        assertTrue(eventos().contains(";MANIFESTO;1;"));

        // reconstrói o mesmo catálogo
        byte[] corpo = catalog.paraManifesto();
        byte[] texto = ("TPF-MANIFESTO;4\n" + new String(corpo, StandardCharsets.UTF_8)).getBytes(StandardCharsets.UTF_8);
        Wire.Manifesto m = Wire.Manifesto.de(4, crypto.seal(texto));
        Catalog.Recuperado r = Reconciler.abrirManifesto(crypto, m);
        assertEquals(3, r.r());
        assertEquals(catalog.listar(), r.entradas());

        // uma réplica muda o campo <versao> de um manifesto antigo: a versão autenticada lá dentro não bate
        Wire.Manifesto reetiquetado = new Wire.Manifesto(9, m.chunkId(), m.versaoChave(), m.salt(), m.nonce(), m.dados());
        assertThrows(GeneralSecurityException.class, () -> Reconciler.abrirManifesto(crypto, reetiquetado));
        // um byte alterado: falha o hash ANTES de decifrar
        byte[] dados = Base64.getDecoder().decode(m.dados());
        dados[3] ^= 1;
        Wire.Manifesto adulterado = new Wire.Manifesto(4, m.chunkId(), m.versaoChave(), m.salt(), m.nonce(),
                Base64.getEncoder().encodeToString(dados));
        GeneralSecurityException e = assertThrows(GeneralSecurityException.class,
                () -> Reconciler.abrirManifesto(crypto, adulterado));
        assertTrue(e.getMessage().contains("SHA-256"));
        // outra master key: não autentica
        assertThrows(GeneralSecurityException.class, () -> Reconciler.abrirManifesto(new ChunkCrypto(new byte[]{
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32}), m));
    }

    @Test
    void desafiosSaoPreCalculadosEUsadosUmaVez() throws Exception {
        montar(System.currentTimeMillis(), "A", "B", "C");
        Sealed s = chunk(1, 5, "A", "B", "C");
        assertEquals(Wire.DESAFIOS_POR_CHUNK, desafios.restantes());
        List<String> linhas = Files.readAllLines(pasta.resolve(Wire.FICHEIRO_DESAFIOS));
        assertEquals(Wire.DESAFIOS_POR_CHUNK, linhas.size());
        assertEquals(5, linhas.get(0).split(";").length);   // chunkId;inicio;comprimento;nonce;esperado
        Desafios.Desafio d = desafios.usarUm(List.of(s.id()));
        assertEquals(Desafios.resposta(Base64.getDecoder().decode(d.nonceB64()), s.ciphertext(), d.inicio(), d.comprimento()),
                d.esperado());
        assertEquals(Wire.DESAFIOS_POR_CHUNK - 1, new Desafios(pasta.resolve(Wire.FICHEIRO_DESAFIOS)).restantes());
        for (int i = 1; i < Wire.DESAFIOS_POR_CHUNK; i++) assertNotNull(desafios.usarUm(List.of(s.id())));
        assertNull(desafios.usarUm(List.of(s.id())));   // esgotados: nunca se reutilizam
    }

    @Test
    void suspeitaNaoReparaMortaRepara() throws Exception {
        long t0 = System.currentTimeMillis();
        montar(t0, "A", "B", "C", "D");
        Sealed s = chunk(1, 5, "A", "B", "C");
        // A fica SUSPEITA (as outras continuam a mandar HB)
        for (String r : List.of("B", "C", "D")) registry.onHeartbeat(r, 0, QUOTA, t0 + SUSPEITA + 500);
        registry.atualizarEstados(t0 + SUSPEITA + 500);
        assertEquals(HeartbeatMonitor.Estado.SUSPEITA, registry.info("A").estado());
        rec.ronda();
        assertFalse(eventos().contains("SUBREPLICADO"));
        assertFalse(eventos().contains("REPARACAO"));

        // A fica MORTA → 2 cópias contam → repara a partir de selados/ para D
        for (String r : List.of("B", "C", "D")) registry.onHeartbeat(r, 0, QUOTA, t0 + MORTA + 500);
        registry.atualizarEstados(t0 + MORTA + 500);
        assertEquals(HeartbeatMonitor.Estado.MORTA, registry.info("A").estado());
        rec.ronda();
        String e = eventos();
        assertTrue(e.contains("SUBREPLICADO;" + s.id() + " 2/3"), e);
        assertTrue(e.contains("REPARACAO;" + s.id() + ";selados;D"), e);
        assertTrue(enviadas.stream().anyMatch(x -> x.startsWith("tpf-r-D STORE;" + s.id())));
        // o ACK de D passa pelo caminho da E2-03 e acrescenta-a ao catálogo
        rep.onAck("D", "ACK;D;" + s.id() + ";" + s.id());
        assertTrue(catalog.copias(s.id()).contains("D"));
        assertEquals(3, catalog.copiasNaoMortas(s.id(), registry).size());
    }

    @Test
    void semSeladosUsaFetchComOHashVerificado() throws Exception {
        long t0 = System.currentTimeMillis();
        montar(t0, "A", "B", "C", "D");
        Sealed s = chunk(1, 5, "A", "B", "C");
        Files.delete(selados.resolve(s.id() + Sealed.EXT_BIN));
        // a cópia de B está adulterada: FETCH de B falha o hash e passa a C
        byte[] mau = s.ciphertext().clone();
        mau[10] ^= 1;
        discos.get("B").put(s.id(), new Sealed(s.id(), s.keyVersion(), s.salt(), s.nonce(), mau));
        for (String r : List.of("B", "C", "D")) registry.onHeartbeat(r, 0, QUOTA, t0 + MORTA + 500);
        registry.atualizarEstados(t0 + MORTA + 500);
        rec.ronda();
        String e = eventos();
        // B e C têm o mesmo atraso de HB → ordem pelo id: B primeiro (hash errado), depois C
        assertTrue(e.contains("INTEGRIDADE;" + s.id() + ";B"), e);
        assertTrue(e.contains("REPARACAO;" + s.id() + ";C;D"), e);
        assertFalse(e.contains("REPARACAO;" + s.id() + ";B;D"), "bytes adulterados nunca são reenviados");
    }

    @Test
    void excessoApagaNaQueTemMenosEspacoLivre() throws Exception {
        long t0 = System.currentTimeMillis();
        montar(t0, "A", "B", "C", "D");
        registry.onHeartbeat("B", 9_000_000, QUOTA, t0);   // B é a mais cheia
        Sealed s = chunk(1, 5, "A", "B", "C", "D");
        rec.ronda();
        String e = eventos();
        assertTrue(e.contains("EXCESSO;" + s.id() + ";4/3"), e);
        assertTrue(e.contains("REMOVIDO;" + s.id() + ";B;excesso"), e);
        assertTrue(enviadas.contains("tpf-r-B DELETE;" + s.id()));
        assertEquals(List.of("A", "C", "D"), catalog.copias(s.id()).stream().sorted().toList());
    }

    @Test
    void configRConvergeNasRondas() throws Exception {
        long t0 = System.currentTimeMillis();
        montar(t0, "A", "B", "C", "D");
        Sealed s = chunk(1, 5, "A", "B", "C");
        catalog.definirR(2);
        rec.ronda();
        assertEquals(2, catalog.copias(s.id()).size());
        catalog.definirR(4);
        rec.ronda();
        assertTrue(eventos().contains("SUBREPLICADO;" + s.id() + " 2/4"));
        assertEquals(2, enviadas.stream().filter(x -> x.contains("STORE;" + s.id())).count());
    }

    @Test
    void inventarioAcrescentaCopiasERemoveDesconhecidos() throws Exception {
        long t0 = System.currentTimeMillis();
        montar(t0, "A", "B", "C", "D");
        Sealed s = chunk(1, 5, "A", "B");
        String desconhecido = "f".repeat(64);
        rec.onInventario("C", List.of(s.id()));   // antes da 1.ª ronda: ignorado
        assertFalse(catalog.copias(s.id()).contains("C"));
        rec.aplicarInventario("C", List.of(s.id(), desconhecido));
        assertTrue(catalog.copias(s.id()).contains("C"));
        assertTrue(enviadas.contains("tpf-r-C DELETE;" + desconhecido));
        // B diz que já não tem o chunk (apagado à mão): sai do catálogo
        rec.aplicarInventario("B", List.of());
        assertFalse(catalog.copias(s.id()).contains("B"));
    }

    @Test
    void posseErradaRetiraACopia() throws Exception {
        long t0 = System.currentTimeMillis();
        montar(t0, "A", "B", "C");
        Sealed s = chunk(1, 5, "A", "B", "C");
        byte[] mau = s.ciphertext().clone();
        for (int i = 0; i < mau.length; i++) mau[i] ^= 1;   // todo o .bin alterado: qualquer intervalo falha
        for (String r : List.of("A", "B", "C")) discos.get(r).put(s.id(), new Sealed(s.id(), 1, s.salt(), s.nonce(), mau));
        rec.desafiarPosse();
        String e = eventos();
        assertTrue(e.contains("POSSE_FALHOU;" + s.id()), e);
        assertEquals(2, catalog.copias(s.id()).size());
        assertEquals(Wire.DESAFIOS_POR_CHUNK - 1, desafios.restantes());
    }

    @Test
    void recuperarDevolveOIntervaloContornandoCopiasCorrompidas() throws Exception {
        long t0 = System.currentTimeMillis();
        montar(t0, "A", "B", "C");
        Sealed c1 = chunk(1, 10, "A", "B", "C");
        Sealed c2 = chunk(11, 20, "A", "B", "C");
        chunk(21, 30, "A", "B", "C");
        // todas as cópias de c1 em A estão corrompidas (GCM: muda-se o nonce, o hash continua certo)
        byte[] outroNonce = c1.nonce().clone();
        outroNonce[0] ^= 1;
        discos.get("A").put(c1.id(), new Sealed(c1.id(), 1, c1.salt(), outroNonce, c1.ciphertext()));
        discos.get("B").put(c2.id(), new Sealed(c2.id(), 1, c2.salt(), c2.nonce(), new byte[]{1, 2, 3}));
        // selados/ apagado: a recuperação parcial não o lê
        for (EntradaCatalogo e : catalog.listar()) Files.delete(selados.resolve(e.chunkId() + Sealed.EXT_BIN));

        Recovery.Resultado r = recovery.recuperarDetalhado(8, 13);
        assertEquals(List.of(8L, 9L, 10L, 11L, 12L, 13L), r.registos().stream().map(Registo::lsn).toList());
        assertEquals("texto número 12", r.registos().get(4).texto());
        assertTrue(r.lsnEmFalta().isEmpty());
        String e = eventos();
        // mesmo atraso de HB → A, B, C por esta ordem: c1 em A falha o GCM → INTEGRIDADE e passa a B
        assertEquals("B", r.replicaPorChunk().get(c1.id()));
        assertTrue(e.contains("INTEGRIDADE;" + c1.id() + ";A"), e);
        assertEquals("A", r.replicaPorChunk().get(c2.id()));
        assertEquals(1, r.falhasIntegridade().size());

        // nenhuma cópia válida → LSN em falta
        for (String x : List.of("A", "B", "C")) discos.get(x).remove(c2.id());
        Recovery.Resultado r2 = recovery.recuperarDetalhado(11, 20);
        assertTrue(r2.registos().isEmpty());
        assertEquals(List.of("11-20"), r2.lsnEmFalta());
    }
}

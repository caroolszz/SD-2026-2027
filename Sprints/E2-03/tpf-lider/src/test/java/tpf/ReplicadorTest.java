package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Caminho de escrita replicada com um hub falso: os testes fazem de réplicas e enviam os ACK. */
class ReplicadorTest {

    private static final long QUOTA = 10_000_000;
    private static final long TIMEOUT = 300;

    @TempDir
    Path pasta;

    /** STORE enviados: "id" da réplica (tirado do tópico). */
    private final List<String> stores = Collections.synchronizedList(new ArrayList<>());
    private Replicador rep;
    private Catalog catalog;
    private ReplicaRegistry registry;

    private void montar(String... replicas) throws Exception {
        Eventos ev = new Eventos(pasta.resolve("eventos.txt"));
        catalog = new Catalog(pasta.resolve(Wire.FICHEIRO_CATALOGO), 3, 2);
        registry = new ReplicaRegistry(60_000, 120_000, ev);
        for (String r : replicas) registry.onHeartbeat(r, 0, QUOTA, System.currentTimeMillis());
        Publicador falso = (topico, msg) -> {
            assertTrue(msg.startsWith("STORE;"));
            stores.add(topico.substring(Wire.PREFIXO_TOPICO_REPLICA.length()));
            return 1;
        };
        rep = new Replicador(catalog, registry, falso, ev, TIMEOUT, 3);
    }

    @AfterEach
    void fechar() {
        if (rep != null) rep.close();
    }

    private Sealed chunk() throws Exception {
        return new ChunkCrypto(new byte[32]).seal(new byte[4096]);
    }

    private String eventos() throws Exception {
        return Files.readString(pasta.resolve("eventos.txt"), StandardCharsets.UTF_8);
    }

    private static void esperar(BooleanSupplier cond, long ms) throws InterruptedException {
        long fim = System.currentTimeMillis() + ms;
        while (!cond.getAsBoolean()) {
            if (System.currentTimeMillis() > fim) throw new AssertionError("condição não atingida em " + ms + " ms");
            Thread.sleep(20);
        }
    }

    private static String ack(String id, String chunkId, String hash) {
        return "ACK;" + id + ";" + chunkId + ";" + hash;
    }

    @Test
    void tresAcksValidosDuravelComTresCopias() throws Exception {
        montar("r1", "r2", "r3");
        Sealed s = chunk();
        rep.novoChunk(s, 1, 9);
        assertEquals(EntradaCatalogo.Estado.SELADO, catalog.entrada(s.id()).estado());
        assertEquals(3, stores.size());
        long tam = s.ciphertext().length;
        assertEquals(tam, registry.info(stores.get(0)).reservados());

        rep.onAck(stores.get(0), ack(stores.get(0), s.id(), s.id()));
        assertEquals(EntradaCatalogo.Estado.SELADO, catalog.entrada(s.id()).estado());   // 1 < 2
        rep.onAck(stores.get(1), ack(stores.get(1), s.id(), s.id()));
        assertEquals(EntradaCatalogo.Estado.DURAVEL, catalog.entrada(s.id()).estado());  // 2 = max(2, 2)
        rep.onAck(stores.get(2), ack(stores.get(2), s.id(), s.id()));

        assertEquals(3, catalog.copias(s.id()).size());
        assertEquals(0, rep.emCurso());
        for (String r : stores) {
            assertEquals(0, registry.info(r).reservados());
            assertEquals(tam, registry.info(r).usados());
        }
        assertTrue(eventos().contains(";DURAVEL;" + s.id()));
    }

    @Test
    void ackComIdDeOutraReplicaERejeitado() throws Exception {
        montar("r1", "r2", "r3");
        Sealed s = chunk();
        rep.novoChunk(s, 1, 1);
        // a ligação autenticada é r1, mas a mensagem diz r2
        rep.onAck("r1", ack("r2", s.id(), s.id()));
        assertTrue(catalog.copias(s.id()).isEmpty());
        assertTrue(eventos().contains(";ACK-REJEITADO;" + s.id() + " r1 id r2 diferente do da ligação"));
    }

    @Test
    void ackDeReplicaQueNaoRecebeuOStoreERejeitado() throws Exception {
        montar("r1", "r2", "r3", "r4");
        Sealed s = chunk();
        rep.novoChunk(s, 1, 1);
        String fora = List.of("r1", "r2", "r3", "r4").stream().filter(r -> !stores.contains(r)).findFirst().orElseThrow();
        rep.onAck(fora, ack(fora, s.id(), s.id()));
        assertTrue(catalog.copias(s.id()).isEmpty());
        assertTrue(eventos().contains("ACK-REJEITADO;" + s.id() + " " + fora + " sem STORE"));
    }

    /** Experiência 8: hash errado → rejeitado; DURAVEL com as outras duas; nova ronda na 4.ª. */
    @Test
    void hashErradoNovaRondaColocaATerceiraCopiaNaQuarta() throws Exception {
        montar("r1", "r2", "r3", "r4");
        Sealed s = chunk();
        rep.novoChunk(s, 1, 1);
        List<String> primeira = new ArrayList<>(stores);
        String ma = primeira.get(0);
        rep.onAck(ma, ack(ma, s.id(), "0".repeat(64)));
        rep.onAck(primeira.get(1), ack(primeira.get(1), s.id(), s.id()));
        rep.onAck(primeira.get(2), ack(primeira.get(2), s.id(), s.id()));
        assertEquals(EntradaCatalogo.Estado.DURAVEL, catalog.entrada(s.id()).estado());
        assertEquals(0, registry.info(ma).reservados());   // reserva libertada logo

        // ao fim de ACK_TIMEOUT_MS: ronda 2 só com a réplica que ainda não foi tentada
        esperar(() -> stores.size() == 4, 3000);
        String quarta = stores.get(3);
        assertFalse(primeira.contains(quarta));
        rep.onAck(quarta, ack(quarta, s.id(), s.id()));
        assertEquals(3, catalog.copias(s.id()).size());
        assertFalse(catalog.copias(s.id()).contains(ma));
        assertTrue(eventos().contains(";RONDA;" + s.id() + " 2"));
    }

    /** Experiência 6: só 2 vivas → DURAVEL e subreplicado (2/3). */
    @Test
    void duasReplicasDuravelESubreplicado() throws Exception {
        montar("r1", "r2");
        Sealed s = chunk();
        rep.novoChunk(s, 1, 1);
        assertEquals(2, stores.size());
        for (String r : List.copyOf(stores)) rep.onAck(r, ack(r, s.id(), s.id()));
        EntradaCatalogo e = catalog.entrada(s.id());
        assertEquals(EntradaCatalogo.Estado.DURAVEL, e.estado());
        assertTrue(e.subreplicado(3));
        assertTrue(eventos().contains(";SUBREPLICADO;" + s.id() + " 2/3"));
        esperar(() -> rep.emCurso() == 0, 3000);   // esgota MAX_RONDAS
    }

    /** Experiência 6: só 1 viva → SELADO e subreplicado (1/3). */
    @Test
    void umaReplicaFicaSelado() throws Exception {
        montar("r1");
        Sealed s = chunk();
        rep.novoChunk(s, 1, 1);
        rep.onAck("r1", ack("r1", s.id(), s.id()));
        assertEquals(EntradaCatalogo.Estado.SELADO, catalog.entrada(s.id()).estado());
        assertTrue(eventos().contains(";SUBREPLICADO;" + s.id() + " 1/3"));
    }

    @Test
    void timeoutLibertaAsReservasEEsgotaAsRondas() throws Exception {
        montar("r1", "r2", "r3");
        Sealed s = chunk();
        rep.novoChunk(s, 1, 1);
        assertEquals(3, stores.size());
        // ninguém responde: ao fim de 3 rondas termina, sem reservas penduradas
        esperar(() -> rep.emCurso() == 0, 5000);
        for (String r : List.of("r1", "r2", "r3")) assertEquals(0, registry.info(r).reservados());
        assertEquals(3, stores.size());   // rondas 2 e 3 sem candidatos (todas já tentadas)
        assertTrue(eventos().contains(s.id() + " 0/3 (fim, 3 rondas)"));
        // um ACK que chegue depois do fim da escrita já não conta
        rep.onAck("r1", ack("r1", s.id(), s.id()));
        assertTrue(catalog.copias(s.id()).isEmpty());
    }
}

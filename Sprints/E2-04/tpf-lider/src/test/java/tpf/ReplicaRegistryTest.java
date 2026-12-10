package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ReplicaRegistryTest {

    @TempDir
    Path pasta;

    private ReplicaRegistry registo() {
        return new ReplicaRegistry(6000, 10000, new Eventos(pasta.resolve("eventos.txt")));
    }

    @Test
    void estadosSeguemOsHeartbeats() throws Exception {
        ReplicaRegistry reg = registo();
        reg.onHeartbeat("r1", 0, 1000, 0);
        assertEquals(HeartbeatMonitor.Estado.VIVA, reg.info("r1").estado());
        reg.atualizarEstados(5999);
        assertEquals(HeartbeatMonitor.Estado.VIVA, reg.info("r1").estado());
        reg.atualizarEstados(6000);
        assertEquals(HeartbeatMonitor.Estado.SUSPEITA, reg.info("r1").estado());
        reg.atualizarEstados(10000);
        assertEquals(HeartbeatMonitor.Estado.MORTA, reg.info("r1").estado());
        reg.onHeartbeat("r1", 0, 1000, 12000);
        assertEquals(HeartbeatMonitor.Estado.VIVA, reg.info("r1").estado());

        String ev = Files.readString(pasta.resolve("eventos.txt"), StandardCharsets.UTF_8);
        assertTrue(ev.contains("ESTADO;r1 VIVA -> SUSPEITA"));
        assertTrue(ev.contains("ESTADO;r1 SUSPEITA -> MORTA"));
        assertTrue(ev.contains("ESTADO;r1 MORTA -> VIVA"));
    }

    @Test
    void mortaNaoEEscolhidaSuspeitaSim() {
        ReplicaRegistry reg = registo();
        reg.onHeartbeat("morta", 0, 10_000_000, 0);
        reg.onHeartbeat("suspeita", 0, 10_000_000, 3000);
        reg.atualizarEstados(10_000);
        List<String> e = reg.reserveAndChoose("c", 1000, 3, Set.of());
        assertEquals(List.of("suspeita"), e);
    }

    @Test
    void reservasConfirmacaoELibertacao() {
        ReplicaRegistry reg = registo();
        long quota = 1_000_000;
        reg.onHeartbeat("r1", 100_000, quota, 0);
        assertEquals(List.of("r1"), reg.reserveAndChoose("c", 200_000, 1, Set.of()));
        assertEquals(quota - 100_000 - 200_000, reg.info("r1").livre());
        reg.confirmarReserva("r1", 200_000);
        assertEquals(0, reg.info("r1").reservados());
        assertEquals(300_000, reg.info("r1").usados());   // não fica sobrestimado até ao próximo HB

        reg.reserveAndChoose("d", 200_000, 1, Set.of());
        reg.libertar("r1", 200_000);
        assertEquals(0, reg.info("r1").reservados());
        assertEquals(quota - 300_000, reg.info("r1").livre());
    }

    /**
     * Critério: reserveAndChoose é atómica. Uma réplica com espaço para UM chunk e muitos chunks
     * selados ao mesmo tempo: só um a escolhe, nem antes nem depois do ACK.
     */
    @Test
    void reserveAndChooseConcorrenteNuncaUltrapassaOEspacoLivre() throws Exception {
        ReplicaRegistry reg = registo();
        long tamanho = 70_000;
        long quota = Wire.MARGEM_BYTES + tamanho + tamanho / 2;   // cabe um, não cabem dois
        reg.onHeartbeat("r1", 0, quota, System.currentTimeMillis());

        int threads = 16;
        ExecutorService ex = Executors.newFixedThreadPool(threads);
        CountDownLatch partida = new CountDownLatch(1);
        List<String> quem = Collections.synchronizedList(new ArrayList<>());
        for (int i = 0; i < threads; i++) {
            String chunk = "chunk-" + i;
            ex.submit(() -> {
                partida.await();
                if (!reg.reserveAndChoose(chunk, tamanho, 1, Set.of()).isEmpty()) {
                    quem.add(chunk);
                    reg.confirmarReserva("r1", tamanho);   // ACK
                }
                return null;
            });
        }
        partida.countDown();
        ex.shutdown();
        assertTrue(ex.awaitTermination(10, TimeUnit.SECONDS));
        assertEquals(1, quem.size(), "escolhida por " + quem);
        assertTrue(reg.info("r1").usados() + reg.info("r1").reservados() <= quota);
        // depois do ACK continua sem espaço para outro
        assertTrue(reg.reserveAndChoose("outro", tamanho, 1, Set.of()).isEmpty());
    }

    @Test
    void removidaDeixaDeSerEscolhidaEIgnoraHeartbeats() {
        ReplicaRegistry reg = registo();
        reg.onHeartbeat("r1", 0, 10_000_000, 0);
        assertTrue(reg.remover("r1"));
        reg.onHeartbeat("r1", 0, 10_000_000, 1);
        assertTrue(reg.reserveAndChoose("c", 1000, 3, Set.of()).isEmpty());
        reg.readmitir("r1");   // registou-se outra vez com um token novo
        reg.onHeartbeat("r1", 0, 10_000_000, 2);
        assertEquals(List.of("r1"), reg.reserveAndChoose("c", 1000, 3, Set.of()));
    }
}

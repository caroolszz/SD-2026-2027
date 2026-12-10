package tpf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ArmazemTest {

    @TempDir
    Path pasta;

    private static byte[] bin(int n, long semente) {
        byte[] b = new byte[n];
        new Random(semente).nextBytes(b);
        return b;
    }

    private static final byte[] HDR = "1;c2FsdA==;bm9uY2U=\n".getBytes(StandardCharsets.US_ASCII);

    @Test
    void guardaComONomeDoHashEActualizaUsados() throws Exception {
        Armazem a = new Armazem(pasta, 100_000);
        byte[] b = bin(4112, 1);
        String id = Armazem.sha256Hex(b);
        assertEquals(Armazem.Resultado.GUARDADO, a.guardar(id, HDR, b));
        assertArrayEquals(b, Files.readAllBytes(pasta.resolve(id + ".bin")));
        assertArrayEquals(HDR, Files.readAllBytes(pasta.resolve(id + ".hdr")));
        assertEquals(4112, a.usados());
        assertEquals(List.of(id), a.inventario());
        try (var s = Files.list(pasta)) {
            assertTrue(s.noneMatch(p -> p.toString().endsWith(".tmp")));
        }
    }

    @Test
    void hashDiferenteDoChunkIdERecusado() throws Exception {
        Armazem a = new Armazem(pasta, 100_000);
        byte[] b = bin(100, 2);
        String outro = Armazem.sha256Hex(bin(100, 3));
        assertEquals(Armazem.Resultado.HASH_ERRADO, a.guardar(outro, HDR, b));
        assertFalse(Files.exists(pasta.resolve(outro + ".bin")));
        assertEquals(0, a.usados());
    }

    @Test
    void quotaExcedidaERecusada() throws Exception {
        Armazem a = new Armazem(pasta, 5000);
        byte[] b1 = bin(4000, 4), b2 = bin(1001, 5);
        assertEquals(Armazem.Resultado.GUARDADO, a.guardar(Armazem.sha256Hex(b1), HDR, b1));
        assertEquals(Armazem.Resultado.QUOTA, a.guardar(Armazem.sha256Hex(b2), HDR, b2));
        assertEquals(4000, a.usados());
        byte[] b3 = bin(1000, 6);   // usados + 1000 = quota: ainda cabe
        assertEquals(Armazem.Resultado.GUARDADO, a.guardar(Armazem.sha256Hex(b3), HDR, b3));
    }

    @Test
    void chunkQueJaExisteNaoEReescrito() throws Exception {
        Armazem a = new Armazem(pasta, 100_000);
        byte[] b = bin(500, 7);
        String id = Armazem.sha256Hex(b);
        a.guardar(id, HDR, b);
        long antes = Files.getLastModifiedTime(pasta.resolve(id + ".bin")).toMillis();
        Thread.sleep(20);
        assertEquals(Armazem.Resultado.JA_EXISTIA, a.guardar(id, HDR, b));
        assertEquals(antes, Files.getLastModifiedTime(pasta.resolve(id + ".bin")).toMillis());
        assertEquals(500, a.usados());   // não conta duas vezes
    }

    @Test
    void chunkIdQueNaoEHexERecusado() throws Exception {
        Armazem a = new Armazem(pasta, 100_000);
        assertEquals(Armazem.Resultado.ID_INVALIDO, a.guardar("../../fora", HDR, bin(10, 8)));
        assertEquals(Armazem.Resultado.ID_INVALIDO, a.guardar("ABC", HDR, bin(10, 8)));
    }

    @Test
    void noArranqueUsadosESomaDosBinEApagaTemporarios() throws Exception {
        Armazem a = new Armazem(pasta, 100_000);
        byte[] b1 = bin(300, 9), b2 = bin(700, 10);
        a.guardar(Armazem.sha256Hex(b1), HDR, b1);
        a.guardar(Armazem.sha256Hex(b2), HDR, b2);
        Files.write(pasta.resolve("meio.bin.tmp"), new byte[50]);   // gravação interrompida
        Armazem depois = new Armazem(pasta, 100_000);
        assertEquals(1000, depois.usados());
        assertFalse(Files.exists(pasta.resolve("meio.bin.tmp")));
        assertEquals(2, depois.inventario().size());
    }

    @Test
    void lerApagarELerIntervaloE204() throws Exception {
        Armazem a = new Armazem(pasta, 100_000);
        byte[] b = bin(5000, 7);
        String id = Armazem.sha256Hex(b);
        a.guardar(id, HDR, b);
        byte[][] lido = a.ler(id);
        assertArrayEquals(HDR, lido[0]);
        assertArrayEquals(b, lido[1]);
        assertArrayEquals(java.util.Arrays.copyOfRange(b, 4000, 5000), a.lerIntervalo(id, 4000, 1024));   // corta no fim
        assertEquals(null, a.ler("0".repeat(64)));
        assertTrue(a.apagar(id));
        assertEquals(0, a.usados());
        assertFalse(a.existe(id));
        assertFalse(a.apagar(id));
        assertEquals(null, a.lerIntervalo(id, 0, 10));
    }
}

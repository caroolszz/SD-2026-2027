package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CatalogTest {

    @TempDir
    Path pasta;

    private Path ficheiro() {
        return pasta.resolve(Wire.FICHEIRO_CATALOGO);
    }

    @Test
    void acksNecessariosSaoMaxDeWMinEMaioria() {
        assertEquals(2, Wire.acksNecessarios(3, 2));
        assertEquals(3, Wire.acksNecessarios(5, 2));
        assertEquals(2, Wire.acksNecessarios(1, 2));   // W_MIN manda: com R = 1 nunca fica DURAVEL
        assertEquals(4, Wire.acksNecessarios(7, 2));
    }

    @Test
    void duravelComDoisAcksDeTres() throws Exception {
        Catalog c = new Catalog(ficheiro(), 3, 2);
        c.adicionar(EntradaCatalogo.nova("abc", 1, 10, 4112));
        assertEquals(EntradaCatalogo.Estado.SELADO, c.entrada("abc").estado());

        Catalog.Confirmacao k1 = c.confirmar("abc", "r1");
        assertTrue(k1.novaCopia());
        assertFalse(k1.ficouDuravel());
        assertEquals(EntradaCatalogo.Estado.SELADO, c.entrada("abc").estado());

        Catalog.Confirmacao k2 = c.confirmar("abc", "r2");
        assertTrue(k2.ficouDuravel());
        assertTrue(k2.entrada().subreplicado(3));   // DURAVEL e subreplicado ao mesmo tempo

        assertFalse(c.confirmar("abc", "r2").novaCopia());   // repetido não conta duas vezes
        Catalog.Confirmacao k3 = c.confirmar("abc", "r3");
        assertFalse(k3.ficouDuravel());
        assertFalse(k3.entrada().subreplicado(3));
        assertEquals(List.of("r1", "r2", "r3"), c.copias("abc"));
        assertNull(c.confirmar("nao-existe", "r1"));
    }

    @Test
    void comRCincoSaoPrecisosTres() throws Exception {
        Catalog c = new Catalog(ficheiro(), 5, 2);
        c.adicionar(EntradaCatalogo.nova("abc", 1, 1, 10));
        c.confirmar("abc", "r1");
        c.confirmar("abc", "r2");
        assertEquals(EntradaCatalogo.Estado.SELADO, c.entrada("abc").estado());
        assertTrue(c.confirmar("abc", "r3").ficouDuravel());
    }

    @Test
    void formatoDoFicheiroESobreviveAoReinicio() throws Exception {
        Catalog c = new Catalog(ficheiro(), 3, 2);
        c.adicionar(EntradaCatalogo.nova("aaa", 1, 120, 69648));
        c.adicionar(EntradaCatalogo.nova("bbb", 121, 130, 4112));
        c.confirmar("aaa", "r1");
        c.confirmar("aaa", "r3");

        List<String> linhas = Files.readAllLines(ficheiro(), StandardCharsets.UTF_8);
        assertEquals(List.of("aaa;1;120;69648;r1,r3;DURAVEL", "bbb;121;130;4112;;SELADO"), linhas);
        assertFalse(Files.exists(pasta.resolve(Wire.FICHEIRO_CATALOGO + ".tmp")));

        Catalog depois = new Catalog(ficheiro(), 3, 2);   // reinício do líder
        assertEquals(c.listar(), depois.listar());
    }
}

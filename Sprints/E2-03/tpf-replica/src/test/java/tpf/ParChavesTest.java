package tpf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ParChavesTest {

    @TempDir
    Path pasta;

    @Test
    void geraNoPrimeiroArranqueEReutilizaDepois() throws Exception {
        ParChaves a = ParChaves.lerOuCriar(pasta);
        assertTrue(a.gerado);
        assertTrue(Files.exists(pasta.resolve(ParChaves.PRIVADA)));
        ParChaves b = ParChaves.lerOuCriar(pasta);
        assertFalse(b.gerado);
        assertArrayEquals(a.publica.getEncoded(), b.publica.getEncoded());
        assertArrayEquals(a.privada.getEncoded(), b.privada.getEncoded());
    }

    @Test
    void provaVerificaComAChavePublicaEmBase64() throws Exception {
        ParChaves p = ParChaves.lerOuCriar(pasta);
        String nonce = Base64.getEncoder().encodeToString(new byte[32]);
        byte[] sig = Ed25519.assinar(p.privada, Ed25519.mensagemRegisto("r1", nonce));
        var pub = Ed25519.chavePublicaB64(p.publicaB64());   // o que o hub faz com o OLA
        assertTrue(Ed25519.verificar(pub, Ed25519.mensagemRegisto("r1", nonce), sig));
        assertFalse(Ed25519.verificar(pub, Ed25519.mensagemRegisto("r2", nonce), sig));
        assertFalse(Ed25519.verificar(pub, Ed25519.mensagemRegisto("r1", nonce + "x"), sig));
    }
}

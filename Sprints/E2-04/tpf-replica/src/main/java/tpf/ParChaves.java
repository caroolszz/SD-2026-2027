package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.util.Base64;

/**
 * Par Ed25519 da réplica, em {@code dados-<id>/}:
 * <ul>
 *   <li>{@code chave-privada.pk8}: PKCS#8, acessível só ao dono</li>
 *   <li>{@code chave-publica.x509}: X.509 (SubjectPublicKeyInfo), também só do dono</li>
 * </ul>
 * Gerado no primeiro arranque e reutilizado depois: é a identidade da réplica perante o hub.
 */
final class ParChaves {

    static final String PRIVADA = "chave-privada.pk8";
    static final String PUBLICA = "chave-publica.x509";

    final PrivateKey privada;
    final PublicKey publica;
    final boolean gerado;

    private ParChaves(PrivateKey privada, PublicKey publica, boolean gerado) {
        this.privada = privada;
        this.publica = publica;
        this.gerado = gerado;
    }

    static ParChaves lerOuCriar(Path pasta) throws IOException, GeneralSecurityException {
        Path fPriv = pasta.resolve(PRIVADA), fPub = pasta.resolve(PUBLICA);
        if (Files.exists(fPriv) && Files.exists(fPub)) {
            return new ParChaves(Ed25519.chavePrivada(Files.readAllBytes(fPriv)),
                    Ed25519.chavePublica(Files.readAllBytes(fPub)), false);
        }
        KeyPair par = Ed25519.gerarPar();
        escrever(fPub, par.getPublic().getEncoded());    // getEncoded() da pública = X.509
        escrever(fPriv, par.getPrivate().getEncoded());  // getEncoded() da privada = PKCS#8
        return new ParChaves(par.getPrivate(), par.getPublic(), true);
    }

    /** Cria o ficheiro vazio, restringe-o ao dono e só depois escreve a chave. */
    private static void escrever(Path f, byte[] dados) throws IOException {
        Files.deleteIfExists(f);
        Files.createFile(f);
        Ficheiros.soDono(f);
        Files.write(f, dados);
    }

    String publicaB64() {
        return Base64.getEncoder().encodeToString(publica.getEncoded());
    }
}

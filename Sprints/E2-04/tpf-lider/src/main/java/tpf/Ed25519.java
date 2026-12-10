package tpf;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;

/**
 * Assinaturas Ed25519 só com classes do JDK ({@code KeyPairGenerator}, {@code Signature},
 * {@code KeyFactory}, {@code X509EncodedKeySpec}, {@code PKCS8EncodedKeySpec}).
 *
 * <p>A mensagem assinada no desafio-resposta é {@code "tpf-registo|" + id + "|" + nonceB64} em UTF-8.
 * A mesma classe existe no projeto {@code tpf-replica}.
 */
public final class Ed25519 {

    public static final String ALGORITMO = "Ed25519";
    public static final String PREFIXO_REGISTO = "tpf-registo|";

    private Ed25519() {}

    public static KeyPair gerarPar() throws GeneralSecurityException {
        return KeyPairGenerator.getInstance(ALGORITMO).generateKeyPair();
    }

    /** Chave pública a partir do formato X.509 (SubjectPublicKeyInfo), como vem em Base64 no OLA. */
    public static PublicKey chavePublica(byte[] x509) throws GeneralSecurityException {
        return KeyFactory.getInstance(ALGORITMO).generatePublic(new X509EncodedKeySpec(x509));
    }

    public static PublicKey chavePublicaB64(String b64) throws GeneralSecurityException {
        try {
            return chavePublica(Base64.getDecoder().decode(b64));
        } catch (IllegalArgumentException e) {
            throw new GeneralSecurityException("Base64 inválido na chave pública", e);
        }
    }

    /** Chave privada a partir do formato PKCS#8. */
    public static PrivateKey chavePrivada(byte[] pkcs8) throws GeneralSecurityException {
        return KeyFactory.getInstance(ALGORITMO).generatePrivate(new PKCS8EncodedKeySpec(pkcs8));
    }

    /** Bytes assinados na PROVA: {@code "tpf-registo|" + id + "|" + nonceB64} (UTF-8). */
    public static byte[] mensagemRegisto(String id, String nonceB64) {
        return (PREFIXO_REGISTO + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8);
    }

    public static byte[] assinar(PrivateKey chave, byte[] mensagem) throws GeneralSecurityException {
        Signature s = Signature.getInstance(ALGORITMO);
        s.initSign(chave);
        s.update(mensagem);
        return s.sign();
    }

    /** Verifica a assinatura. Devolve false (nunca lança) para assinaturas mal formadas. */
    public static boolean verificar(PublicKey chave, byte[] mensagem, byte[] assinatura) {
        try {
            Signature s = Signature.getInstance(ALGORITMO);
            s.initVerify(chave);
            s.update(mensagem);
            return s.verify(assinatura);
        } catch (GeneralSecurityException | RuntimeException e) {
            return false;
        }
    }
}

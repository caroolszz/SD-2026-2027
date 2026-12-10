package tpf;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Os chunks guardados pela réplica em {@code dados-<id>/}: {@code <chunkId>.bin} (texto cifrado)
 * e {@code <chunkId>.hdr} (keyVersion;salt;nonce). Só bytes cifrados: a réplica nunca vê a master
 * key, o catálogo nem registos em claro.
 *
 * <p>Não é thread-safe: é usado só pela thread "trabalho" da réplica.
 */
final class Armazem {

    enum Resultado { GUARDADO, JA_EXISTIA, QUOTA, HASH_ERRADO, ID_INVALIDO }

    static final String EXT_BIN = ".bin";
    static final String EXT_HDR = ".hdr";

    /** O chunkId vira nome de ficheiro: só 64 hex minúsculos (impede "../" e afins). */
    private static final Pattern CHUNK_ID = Pattern.compile("[0-9a-f]{64}");

    private final Path pasta;
    private final long quota;
    private long usados;

    Armazem(Path pasta, long quota) throws IOException {
        this.pasta = pasta;
        this.quota = quota;
        Files.createDirectories(pasta);
        try (DirectoryStream<Path> tmp = Files.newDirectoryStream(pasta, "*.tmp")) {
            for (Path p : tmp) Files.deleteIfExists(p);   // restos de uma gravação interrompida
        }
        // usados = soma dos .bin da pasta
        long soma = 0;
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(pasta, "*" + EXT_BIN)) {
            for (Path p : ds) soma += Files.size(p);
        }
        this.usados = soma;
    }

    long usados() { return usados; }

    long quota() { return quota; }

    static boolean idValido(String chunkId) {
        return chunkId != null && CHUNK_ID.matcher(chunkId).matches();
    }

    boolean existe(String chunkId) {
        return Files.exists(pasta.resolve(chunkId + EXT_BIN)) && Files.exists(pasta.resolve(chunkId + EXT_HDR));
    }

    /**
     * STORE: (0) já existe → JA_EXISTIA sem reescrever; (1) não cabe na quota → QUOTA;
     * (2) SHA-256 do .bin ≠ chunkId → HASH_ERRADO; (3) grava .hdr e .bin (temporário + ATOMIC_MOVE)
     * e atualiza usados → GUARDADO. Só depois disto o chamador pode enviar o ACK.
     */
    Resultado guardar(String chunkId, byte[] hdr, byte[] bin) throws IOException {
        if (!idValido(chunkId)) return Resultado.ID_INVALIDO;
        if (existe(chunkId)) return Resultado.JA_EXISTIA;
        if (usados + bin.length > quota) return Resultado.QUOTA;
        if (!sha256Hex(bin).equals(chunkId)) return Resultado.HASH_ERRADO;
        // .hdr primeiro: um .bin sem .hdr nunca existe
        Ficheiros.gravarAtomico(pasta.resolve(chunkId + EXT_HDR), hdr);
        Ficheiros.gravarAtomico(pasta.resolve(chunkId + EXT_BIN), bin);
        usados += bin.length;
        return Resultado.GUARDADO;
    }

    /** E2-04, FETCH: {hdr, bin} tal como estão no disco, sem verificar nada (quem verifica é o líder); null se não existir. */
    byte[][] ler(String chunkId) throws IOException {
        if (!idValido(chunkId) || !existe(chunkId)) return null;
        return new byte[][]{Files.readAllBytes(pasta.resolve(chunkId + EXT_HDR)),
                Files.readAllBytes(pasta.resolve(chunkId + EXT_BIN))};
    }

    /** E2-04, DELETE: apaga .bin e depois .hdr e desconta o espaço. false se não existia. */
    boolean apagar(String chunkId) throws IOException {
        if (!idValido(chunkId)) return false;
        Path bin = pasta.resolve(chunkId + EXT_BIN);
        long tamanho = Files.exists(bin) ? Files.size(bin) : 0;
        boolean existia = Files.deleteIfExists(bin);   // .bin primeiro: nunca fica um .bin sem .hdr
        existia |= Files.deleteIfExists(pasta.resolve(chunkId + EXT_HDR));
        usados -= tamanho;
        return existia;
    }

    /** E2-04, POSSE?: até {@code comprimento} bytes do .bin a partir de {@code inicio}; null se não existir. */
    byte[] lerIntervalo(String chunkId, int inicio, int comprimento) throws IOException {
        if (!idValido(chunkId) || !existe(chunkId) || inicio < 0 || comprimento < 0) return null;
        try (java.nio.channels.FileChannel ch = java.nio.channels.FileChannel.open(pasta.resolve(chunkId + EXT_BIN))) {
            long fim = Math.min(ch.size(), (long) inicio + comprimento);
            int n = (int) Math.max(0, fim - inicio);
            java.nio.ByteBuffer b = java.nio.ByteBuffer.allocate(n);
            while (b.hasRemaining() && ch.read(b, inicio + b.position()) > 0) { }
            return java.util.Arrays.copyOf(b.array(), b.position());
        }
    }

    /** chunkId de todos os chunks completos (.bin e .hdr). */
    List<String> inventario() throws IOException {
        List<String> ids = new ArrayList<>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(pasta, "*" + EXT_BIN)) {
            for (Path p : ds) {
                String nome = p.getFileName().toString();
                String id = nome.substring(0, nome.length() - EXT_BIN.length());
                if (idValido(id) && Files.exists(pasta.resolve(id + EXT_HDR))) ids.add(id);
            }
        }
        ids.sort(null);
        return ids;
    }

    static String sha256Hex(byte[] dados) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(dados));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}

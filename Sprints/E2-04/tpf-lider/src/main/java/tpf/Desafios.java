package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Deque;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Desafios de posse pré-calculados (E2-04), em {@code desafios.txt}:
 * <pre>
 *   chunkId;inicio;comprimento;nonce;esperado      (uma linha por desafio ainda NÃO usado)
 * </pre>
 * Na selagem o líder ainda tem os bytes do {@code .bin}: escolhe {@code DESAFIOS_POR_CHUNK}
 * intervalos aleatórios de {@code DESAFIO_BYTES}, um nonce aleatório para cada um, e guarda a
 * resposta certa {@code SHA-256(nonce || bytes[inicio, inicio+comprimento))}. Assim o líder não
 * precisa de guardar (nem de ler) o chunk para verificar uma réplica.
 *
 * <p>Um desafio usado sai do ficheiro (reescrito atomicamente): a resposta ficou exposta na rede
 * e uma réplica que só a guardasse passaria nele outra vez sem ter os bytes.
 *
 * <p>Thread-safe: métodos {@code synchronized} (selagem, recuperação e reconciliador).
 */
final class Desafios {

    record Desafio(String chunkId, int inicio, int comprimento, String nonceB64, String esperado) {
        String paraLinha() { return chunkId + ";" + inicio + ";" + comprimento + ";" + nonceB64 + ";" + esperado; }

        static Desafio deLinha(String l) {
            String[] p = l.strip().split(";", -1);
            if (p.length != 5) throw new IllegalArgumentException("desafios.txt: linha inválida: " + l);
            return new Desafio(p[0], Integer.parseInt(p[1]), Integer.parseInt(p[2]), p[3], p[4]);
        }
    }

    private final Path ficheiro;
    private final SecureRandom aleatorio = new SecureRandom();
    private final Map<String, Deque<Desafio>> porChunk = new LinkedHashMap<>();

    Desafios(Path ficheiro) throws IOException {
        this.ficheiro = ficheiro;
        if (Files.exists(ficheiro)) {
            for (String l : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
                if (l.isBlank()) continue;
                Desafio d = Desafio.deLinha(l);
                porChunk.computeIfAbsent(d.chunkId(), k -> new ArrayDeque<>()).add(d);
            }
        }
    }

    /** Na selagem (ou na recuperação total): gera os desafios do chunk a partir dos seus bytes cifrados. */
    synchronized void gerar(String chunkId, byte[] bin) throws IOException {
        if (porChunk.containsKey(chunkId) || bin.length == 0) return;
        int comprimento = Math.min(Wire.DESAFIO_BYTES, bin.length);
        Deque<Desafio> l = new ArrayDeque<>();
        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            int inicio = aleatorio.nextInt(bin.length - comprimento + 1);
            byte[] nonce = new byte[16];
            aleatorio.nextBytes(nonce);
            l.add(new Desafio(chunkId, inicio, comprimento, Base64.getEncoder().encodeToString(nonce),
                    resposta(nonce, bin, inicio, comprimento)));
        }
        porChunk.put(chunkId, l);
        gravar();
    }

    /** Um desafio ainda não usado de um dos chunks dados (escolhido ao acaso), já retirado do ficheiro. */
    synchronized Desafio usarUm(List<String> chunksPossiveis) throws IOException {
        List<String> comDesafios = new ArrayList<>();
        for (String c : chunksPossiveis) {
            Deque<Desafio> d = porChunk.get(c);
            if (d != null && !d.isEmpty()) comDesafios.add(c);
        }
        if (comDesafios.isEmpty()) return null;
        String c = comDesafios.get(aleatorio.nextInt(comDesafios.size()));
        Desafio d = porChunk.get(c).poll();
        gravar();
        return d;
    }

    synchronized int restantes() {
        int n = 0;
        for (Deque<Desafio> d : porChunk.values()) n += d.size();
        return n;
    }

    /** {@code SHA-256(nonce || bin[inicio, inicio+comprimento))} em hexadecimal. A réplica faz o mesmo cálculo. */
    static String resposta(byte[] nonce, byte[] bin, int inicio, int comprimento) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(nonce);
            md.update(bin, inicio, comprimento);
            return HexFormat.of().formatHex(md.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private void gravar() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (Deque<Desafio> l : porChunk.values()) for (Desafio d : l) sb.append(d.paraLinha()).append('\n');
        Ficheiros.gravarAtomico(ficheiro, sb.toString());
    }
}

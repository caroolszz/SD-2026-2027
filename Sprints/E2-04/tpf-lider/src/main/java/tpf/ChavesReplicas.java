package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * O ficheiro {@code replicas.txt}: uma linha {@code id;chavePublicaB64} por réplica registada.
 *
 * <p>Cada alteração reescreve o ficheiro inteiro de forma atómica (temporário + {@code ATOMIC_MOVE}).
 * Todos os métodos são {@code synchronized}: são chamados pelas threads do WebSocket (registo) e
 * pelas threads da JDA ({@code /replica-remover}, {@code /estado}).
 */
final class ChavesReplicas {

    private final Path ficheiro;
    private final Map<String, String> chaves = new LinkedHashMap<>();

    ChavesReplicas(Path ficheiro) throws IOException {
        this.ficheiro = ficheiro;
        if (Files.exists(ficheiro)) {
            for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
                if (linha.isBlank()) continue;
                String[] p = linha.strip().split(";", -1);
                if (p.length != 2 || !PubSubHub.idValido(p[0])) {
                    throw new IllegalStateException(ficheiro + ": linha inválida: " + linha);
                }
                chaves.put(p[0], p[1]);
            }
        }
    }

    synchronized String chave(String id) {
        return chaves.get(id);
    }

    synchronized boolean contem(String id) {
        return chaves.containsKey(id);
    }

    synchronized List<String> ids() {
        return List.copyOf(chaves.keySet());
    }

    /**
     * Grava uma réplica nova. Falha (devolve false) se o id já existir: dois registos concorrentes
     * com o mesmo id não se podem sobrepor.
     */
    synchronized boolean adicionar(String id, String chaveB64) throws IOException {
        if (chaves.containsKey(id)) return false;
        chaves.put(id, chaveB64);
        try {
            gravar();
        } catch (IOException e) {
            chaves.remove(id);
            throw e;
        }
        return true;
    }

    /** Revoga a chave (/replica-remover). Devolve false se o id não existir. */
    synchronized boolean remover(String id) throws IOException {
        String antiga = chaves.remove(id);
        if (antiga == null) return false;
        try {
            gravar();
        } catch (IOException e) {
            chaves.put(id, antiga);
            throw e;
        }
        return true;
    }

    private void gravar() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> e : chaves.entrySet()) {
            sb.append(e.getKey()).append(';').append(e.getValue()).append('\n');
        }
        Ficheiros.gravarAtomico(ficheiro, sb.toString());
    }
}

package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Catálogo do líder: para cada chunk, o intervalo de LSN, o tamanho, onde estão as cópias
 * confirmadas e o estado. Persistido em {@code catalogo.txt}, reescrito atomicamente
 * (temporário + {@code ATOMIC_MOVE}) a cada alteração e carregado no arranque.
 *
 * <p>Um chunk passa a DURAVEL quando o número de cópias confirmadas é pelo menos
 * {@code max(W_MIN, ⌊R/2⌋+1)}. Não volta a SELADO.
 *
 * <p><b>Concorrência.</b> Chamado pela thread de selagem ({@link #adicionar}), pelas threads do
 * WebSocket ({@link #confirmar}, via {@link Replicador}) e pelas threads da JDA (/estado). Todos os
 * métodos são {@code synchronized}; a gravação é feita dentro da mesma secção crítica, para o
 * ficheiro nunca ficar com uma versão mais antiga do que outra já gravada.
 */
public final class Catalog {

    /** Resultado de {@link #confirmar}. */
    public record Confirmacao(boolean novaCopia, boolean ficouDuravel, EntradaCatalogo entrada) {}

    private final Path ficheiro;
    private final int r;
    private final int wMin;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();

    public Catalog(Path ficheiro, int r, int wMin) throws IOException {
        this.ficheiro = ficheiro;
        this.r = r;
        this.wMin = wMin;
        if (Files.exists(ficheiro)) {
            for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
                if (linha.isBlank()) continue;
                EntradaCatalogo e = EntradaCatalogo.deLinha(linha);
                entradas.put(e.chunkId(), e);
            }
        }
    }

    public int r() { return r; }

    public int acksNecessarios() { return Wire.acksNecessarios(r, wMin); }

    /** Novo chunk selado (estado SELADO, sem cópias). Devolve false se já existir. */
    public synchronized boolean adicionar(EntradaCatalogo e) throws IOException {
        if (entradas.containsKey(e.chunkId())) return false;
        entradas.put(e.chunkId(), e);
        try {
            gravarAtomico();
        } catch (IOException ex) {
            entradas.remove(e.chunkId());
            throw ex;
        }
        return true;
    }

    /**
     * ACK válido de {@code replica} para {@code chunkId}: acrescenta-a às cópias e, se atingir
     * {@code max(W_MIN, maioria de R)}, passa o chunk a DURAVEL.
     *
     * @return null se o chunk não existir
     */
    public synchronized Confirmacao confirmar(String chunkId, String replica) throws IOException {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null) return null;
        if (e.replicas().contains(replica)) return new Confirmacao(false, false, e);
        boolean duravel = e.copias() + 1 >= acksNecessarios();
        EntradaCatalogo.Estado novo = duravel ? EntradaCatalogo.Estado.DURAVEL : e.estado();
        EntradaCatalogo nova = e.comReplica(replica, novo);
        entradas.put(chunkId, nova);
        try {
            gravarAtomico();
        } catch (IOException ex) {
            entradas.put(chunkId, e);
            throw ex;
        }
        return new Confirmacao(true, e.estado() != novo, nova);
    }

    /** Réplicas com cópia confirmada do chunk (vazia se não existir). */
    public synchronized List<String> copias(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? List.of() : e.replicas();
    }

    public synchronized EntradaCatalogo entrada(String chunkId) {
        return entradas.get(chunkId);
    }

    public synchronized boolean contem(String chunkId) {
        return entradas.containsKey(chunkId);
    }

    public synchronized List<EntradaCatalogo> listar() {
        return new ArrayList<>(entradas.values());
    }

    /** Reescreve {@code catalogo.txt} inteiro: temporário + fsync + ATOMIC_MOVE. */
    public synchronized void gravarAtomico() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) sb.append(e.paraLinha()).append('\n');
        Ficheiros.gravarAtomico(ficheiro, sb.toString());
    }
}

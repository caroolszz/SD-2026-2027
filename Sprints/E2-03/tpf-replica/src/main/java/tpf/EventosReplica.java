package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * {@code eventos-<id>.txt}: uma linha {@code instante;evento;detalhe} por evento
 * ({@code LIGADO}, {@code DESLIGADO}, {@code RELIGAR <ms>}, {@code STORE}, {@code QUOTA}, {@code ERRO}, ...).
 */
final class EventosReplica {

    private final Path ficheiro;
    private final String id;

    EventosReplica(Path ficheiro, String id) {
        this.ficheiro = ficheiro;
        this.id = id;
    }

    synchronized void registar(String evento, String detalhe) {
        String limpo = detalhe.replace(';', ',').replace('\n', ' ').replace('\r', ' ');
        String linha = Instant.now().truncatedTo(ChronoUnit.MILLIS) + ";" + evento + ";" + limpo + "\n";
        try {
            Files.writeString(ficheiro, linha, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("[" + id + "] não foi possível escrever em " + ficheiro + ": " + e.getMessage());
        }
        System.out.println("[" + id + "] " + evento + " " + limpo);
    }
}

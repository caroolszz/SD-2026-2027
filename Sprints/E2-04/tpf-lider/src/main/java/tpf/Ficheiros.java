package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

/** Escrita atómica de ficheiros: temporário + fsync + {@code ATOMIC_MOVE}. */
final class Ficheiros {

    private Ficheiros() {}

    /**
     * Substitui {@code destino} por {@code dados} de forma atómica: quem ler o ficheiro (ou o líder,
     * depois de uma queda) vê sempre a versão antiga completa ou a nova completa, nunca metade.
     */
    static void gravarAtomico(Path destino, byte[] dados) throws IOException {
        Path pasta = destino.toAbsolutePath().getParent();
        if (pasta != null) Files.createDirectories(pasta);
        Path tmp = destino.resolveSibling(destino.getFileName() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer b = ByteBuffer.wrap(dados);
            while (b.hasRemaining()) ch.write(b);
            ch.force(true);
        }
        Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    static void gravarAtomico(Path destino, String texto) throws IOException {
        gravarAtomico(destino, texto.getBytes(StandardCharsets.UTF_8));
    }
}

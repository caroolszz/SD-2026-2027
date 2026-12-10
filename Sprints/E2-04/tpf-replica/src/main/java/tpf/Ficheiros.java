package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.attribute.UserPrincipal;
import java.util.EnumSet;
import java.util.List;

/** Escrita atómica e permissões "só o dono". */
final class Ficheiros {

    private Ficheiros() {}

    /** Temporário + fsync + {@code ATOMIC_MOVE}: o destino nunca fica meio escrito. */
    static void gravarAtomico(Path destino, byte[] dados) throws IOException {
        Path tmp = destino.resolveSibling(destino.getFileName() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer b = ByteBuffer.wrap(dados);
            while (b.hasRemaining()) ch.write(b);
            ch.force(true);
        }
        Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    static boolean posix() {
        return FileSystems.getDefault().supportedFileAttributeViews().contains("posix");
    }

    /**
     * Deixa o ficheiro acessível apenas ao dono. POSIX: {@code rw-------} (0600).
     * Windows: ACL com uma única entrada, para o dono (ler, escrever, apagar).
     */
    static void soDono(Path ficheiro) throws IOException {
        if (posix()) {
            Files.setPosixFilePermissions(ficheiro, PosixFilePermissions.fromString("rw-------"));
            return;
        }
        AclFileAttributeView vista = Files.getFileAttributeView(ficheiro, AclFileAttributeView.class);
        if (vista == null) return;
        UserPrincipal dono = Files.getOwner(ficheiro);
        AclEntry entrada = AclEntry.newBuilder()
                .setType(AclEntryType.ALLOW)
                .setPrincipal(dono)
                .setPermissions(EnumSet.of(AclEntryPermission.READ_DATA, AclEntryPermission.WRITE_DATA,
                        AclEntryPermission.APPEND_DATA, AclEntryPermission.READ_ATTRIBUTES,
                        AclEntryPermission.WRITE_ATTRIBUTES, AclEntryPermission.READ_NAMED_ATTRS,
                        AclEntryPermission.WRITE_NAMED_ATTRS, AclEntryPermission.READ_ACL,
                        AclEntryPermission.WRITE_ACL, AclEntryPermission.SYNCHRONIZE, AclEntryPermission.DELETE))
                .build();
        vista.setAcl(List.of(entrada));
    }
}

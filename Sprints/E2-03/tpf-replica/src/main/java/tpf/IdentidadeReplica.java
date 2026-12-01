package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.attribute.UserPrincipal;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.EnumSet;
import java.util.List;

/** Persiste o par Ed25519 da réplica com acesso reservado ao dono. */
record IdentidadeReplica(KeyPair chaves, boolean criada) {
    private static final String PRIVADA = "chave-privada.der";
    private static final String PUBLICA = "chave-publica.der";

    static IdentidadeReplica abrir(Path dados) throws IOException, GeneralSecurityException {
        Path pasta = dados.resolve("chaves");
        if (!Files.notExists(pasta, LinkOption.NOFOLLOW_LINKS)) {
            if (!Files.isDirectory(pasta, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("A pasta de chaves não é uma pasta regular");
            }
            Path privada = pasta.resolve(PRIVADA);
            Path publica = pasta.resolve(PUBLICA);
            verificarPermissoes(privada);
            verificarPermissoes(publica);
            KeyFactory fabrica = KeyFactory.getInstance("Ed25519");
            KeyPair par = new KeyPair(
                    fabrica.generatePublic(new X509EncodedKeySpec(Files.readAllBytes(publica))),
                    fabrica.generatePrivate(new PKCS8EncodedKeySpec(Files.readAllBytes(privada))));
            verificarPar(par);
            return new IdentidadeReplica(par, false);
        }

        KeyPair par = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        // O diretório é publicado de uma vez, com os dois ficheiros já protegidos e gravados.
        Path temporario = Files.createTempDirectory(dados, ".chaves-");
        try {
            gravar(temporario.resolve(PRIVADA), par.getPrivate().getEncoded());
            gravar(temporario.resolve(PUBLICA), par.getPublic().getEncoded());
            Files.move(temporario, pasta, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException | RuntimeException e) {
            try {
                Files.deleteIfExists(temporario.resolve(PRIVADA));
                Files.deleteIfExists(temporario.resolve(PUBLICA));
                Files.deleteIfExists(temporario);
            } catch (IOException limpeza) {
                e.addSuppressed(limpeza);
            }
            throw e;
        }
        return new IdentidadeReplica(par, true);
    }

    private static void gravar(Path ficheiro, byte[] bytes) throws IOException {
        Files.createFile(ficheiro, permissoesCriacao(ficheiro.getParent()));
        verificarPermissoes(ficheiro);
        Files.write(ficheiro, bytes, StandardOpenOption.WRITE, StandardOpenOption.SYNC);
    }

    private static FileAttribute<?> permissoesCriacao(Path pasta) throws IOException {
        if (Files.getFileAttributeView(pasta, PosixFileAttributeView.class) != null) {
            return PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"));
        }
        if (Files.getFileAttributeView(pasta, AclFileAttributeView.class) == null) {
            throw new IOException("O sistema de ficheiros não permite proteger as chaves");
        }
        AclEntry acesso = AclEntry.newBuilder().setType(AclEntryType.ALLOW).setPrincipal(utilizador(pasta))
                .setPermissions(EnumSet.allOf(AclEntryPermission.class)).build();
        return new FileAttribute<List<AclEntry>>() {
            @Override public String name() { return "acl:acl"; }
            @Override public List<AclEntry> value() { return List.of(acesso); }
        };
    }

    private static void verificarPermissoes(Path ficheiro) throws IOException {
        if (!Files.isRegularFile(ficheiro, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Ficheiro de chave em falta ou inválido: " + ficheiro.getFileName());
        }
        UserPrincipal utilizador = utilizador(ficheiro);
        PosixFileAttributeView posix = Files.getFileAttributeView(ficheiro, PosixFileAttributeView.class,
                LinkOption.NOFOLLOW_LINKS);
        if (posix != null) {
            var atributos = posix.readAttributes();
            if (atributos.owner().equals(utilizador)
                    && atributos.permissions().equals(PosixFilePermissions.fromString("rw-------"))) return;
        } else {
            AclFileAttributeView acl = Files.getFileAttributeView(ficheiro, AclFileAttributeView.class,
                    LinkOption.NOFOLLOW_LINKS);
            if (acl != null && acl.getOwner().equals(utilizador)) {
                List<AclEntry> entradas = acl.getAcl();
                if (entradas.size() == 1 && entradas.get(0).type() == AclEntryType.ALLOW
                        && entradas.get(0).principal().equals(utilizador)
                        && entradas.get(0).flags().isEmpty()) return;
            }
        }
        throw new IOException("A chave deve ter acesso reservado ao dono: " + ficheiro.getFileName());
    }

    private static UserPrincipal utilizador(Path caminho) throws IOException {
        return caminho.getFileSystem().getUserPrincipalLookupService()
                .lookupPrincipalByName(System.getProperty("user.name"));
    }

    private static void verificarPar(KeyPair chaves) throws GeneralSecurityException {
        Signature assinatura = Signature.getInstance("Ed25519");
        assinatura.initSign(chaves.getPrivate());
        byte[] prova = assinatura.sign();
        assinatura.initVerify(chaves.getPublic());
        if (!assinatura.verify(prova)) throw new GeneralSecurityException("As chaves da réplica não formam um par");
    }
}

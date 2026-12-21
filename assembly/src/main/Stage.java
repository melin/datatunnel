import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.stream.Stream;

// Executed in the build JDK. Only explicitly selected libraries enter the user archive.
class Stage {
    static String digest(Path p) throws Exception {
        var md = MessageDigest.getInstance("SHA-256");
        try (var in = Files.newInputStream(p)) {
            in.transferTo(new java.security.DigestOutputStream(java.io.OutputStream.nullOutputStream(), md));
        }
        return HexFormat.of().formatHex(md.digest()) + "  ";
    }

    private static String revision() throws Exception {
        // Source archives without Git metadata must not claim a commit identity.
        try {
            var git = new ProcessBuilder("git", "rev-parse", "HEAD")
                    .redirectError(ProcessBuilder.Redirect.DISCARD).start();
            String sha = new String(git.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.US_ASCII).trim();
            if (git.waitFor() == 0 && sha.matches("[0-9a-f]{40}")) return sha;
        } catch (java.io.IOException unavailable) {
            // Git is optional when building a source archive.
        }
        return "UNKNOWN";
    }

    public static void main(String[] args) throws Exception {
        Path root = Path.of(args[0]);
        String suffix = "-spark-" + args[1] + "_" + args[2] + ".jar";
        for (String dir : List.of("connectors", "drivers", "lib/cli")) Files.createDirectories(root.resolve(dir));
        try (Stream<Path> files = Files.list(Path.of(args[3]))) {
            for (Path file : files.toList()) {
                String name = file.getFileName().toString();
                if (!name.endsWith(".jar") || name.startsWith("jsch-0.")) continue;
                String dir = "lib";
                if (name.startsWith("datatunnel-")) {
                    if (!name.endsWith(suffix) && !name.equals("datatunnel-sdk-" + args[4] + ".jar"))
                        throw new IllegalArgumentException(name);
                    if (name.startsWith("datatunnel-connector-"))
                        dir = "connectors/" + name.substring("datatunnel-connector-".length(), name.indexOf("-" + args[4]));
                } else if (!name.matches("(superior-common-parser|superior-spark-parser|bee|hibernate-validator|validation-api|jboss-logging|classmate|commons-net|commons-pool2|jsch|zip4j|kotlin-stdlib|jdom2|ini4j)-[0-9].*")) {
                    continue;
                }
                if (Files.isSymbolicLink(file)) throw new IllegalArgumentException(name);
                Files.copy(file, Files.createDirectories(root.resolve(dir)).resolve(name));
            }
        }
        if (!Files.isRegularFile(root.resolve("lib/datatunnel-core-" + args[4] + suffix)))
            throw new IllegalStateException("missing core");
        Files.writeString(root.resolve("release.json"), String.format(
            "{\"commit\":\"%s\",\"version\":\"%s\",\"line\":\"%s\",\"spark\":\"%s\",\"scala\":\"%s\"}%n",
            revision(), args[4], args[1], args[5], args[6]));
        var sums = new StringBuilder();
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path p : paths.sorted().toList()) {
                if (Files.isSymbolicLink(p)) throw new IllegalArgumentException(p.toString());
                if (Files.isRegularFile(p)) sums.append(digest(p)).append(root.relativize(p)).append('\n');
            }
        }
        Files.writeString(root.resolve("SHA256SUMS"), sums);
    }
}

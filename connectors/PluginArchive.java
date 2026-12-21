import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.jar.JarFile;
import java.util.zip.*;

// JDK 17 build tool. Read SPI metadata without loading plugin code or starting Spark.
class PluginArchive {
    static String token(String value) {
        if (!value.matches("[A-Za-z0-9][A-Za-z0-9_.-]*")) throw new IllegalArgumentException(value);
        return value;
    }

    static String services(Path plugin) throws IOException {
        var bindings = new TreeMap<String, String>();
        try (var jar = new JarFile(plugin.toFile())) {
            for (var direction : List.of("Source", "Sink")) {
                var entry = jar.getJarEntry("META-INF/services/com.superior.datatunnel.api.DataTunnel" + direction);
                if (entry == null) continue;
                try (var lines = new BufferedReader(new InputStreamReader(jar.getInputStream(entry), StandardCharsets.UTF_8))) {
                    for (String line; (line = lines.readLine()) != null; ) {
                        String mapping = line.split("#", 2)[0].trim();
                        if (mapping.isEmpty()) continue;
                        String[] pair = mapping.split("=", 2);
                        if (pair.length != 2) throw new IOException("Invalid SPI entry " + mapping);
                        String name = token(pair[0].trim()).toLowerCase(Locale.ROOT);
                        String type = pair[1].trim();
                        if (!type.matches("[A-Za-z_$][A-Za-z0-9_$]*(\\.[A-Za-z_$][A-Za-z0-9_$]*)+")
                                || jar.getJarEntry(type.replace('.', '/') + ".class") == null)
                            throw new IOException("Missing provider " + type);
                        String key = direction.toLowerCase(Locale.ROOT) + "." + name;
                        if (bindings.putIfAbsent(key, type) != null) throw new IOException("Duplicate SPI " + key);
                    }
                }
            }
        }
        var result = new StringJoiner(",");
        bindings.forEach((key, type) -> result.add("\"" + key + "\":\"" + type + "\""));
        return result.toString();
    }

    static String write(ZipOutputStream zip, String name, InputStream input) throws Exception {
        var entry = new ZipEntry(name);
        entry.setTimeLocal(java.time.LocalDateTime.of(2000, 1, 1, 0, 0));
        zip.putNextEntry(entry);
        var hash = MessageDigest.getInstance("SHA-256");
        try (input) {
            var buffer = new byte[65536];
            for (int n; (n = input.read(buffer)) != -1; ) {
                hash.update(buffer, 0, n);
                zip.write(buffer, 0, n);
            }
        }
        zip.closeEntry();
        return HexFormat.of().formatHex(hash.digest()) + "  " + name + "\n";
    }

    static InputStream bytes(String value) {
        return new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
    }

    public static void main(String[] args) throws Exception {
        if ("pom".equals(args[0])) return;
        String module = token(args[1].substring("datatunnel-connector-".length()));
        Path jar = Path.of(args[2]).toAbsolutePath();
        String version = token(args[3]);
        String core = token(args[4]);
        String line = token(args[5]);
        String scala = token(args[6]);
        String stem = "datatunnel-connector-" + module + "-" + version + "-spark-" + line + "_" + scala;
        Path output = jar.resolveSibling(stem + ".zip");
        String spi = services(jar);
        if (spi.isEmpty()) {
            if ("lake".equals(module)) return; // shared library without a DataTunnel SPI
            throw new IOException("Missing connector SPI in " + jar);
        }
        String descriptor = String.format(
                "{\"format\":1,\"module\":\"%s\",\"version\":\"%s\",\"core\":\"%s\",\"spark\":\"%s\",\"scala\":\"%s\",\"services\":{%s}}%n",
                module, version, core, line, scala, spi);
        var files = new TreeMap<String, Path>();
        files.put("connector.jar", jar);
        files.put("LICENSE", Path.of(args[7]));
        if ("kafka".equals(module)) {
            Path clients = Path.of(args[8]);
            if (!clients.getFileName().toString().equals("kafka-clients-" + token(args[9]) + ".jar"))
                throw new IOException("Expected pinned Kafka client");
            try (var lib = new JarFile(clients.toFile())) {
                if (lib.getEntry("LICENSE") == null || lib.getEntry("NOTICE") == null)
                    throw new IOException("Kafka license or notice missing");
            }
            files.put("lib/" + clients.getFileName(), clients);
        }
        Path tmp = Files.createTempFile(output.getParent(), "plugin-", ".tmp");
        try {
            try (var zip = new ZipOutputStream(Files.newOutputStream(tmp))) {
                var sums = new StringBuilder(write(zip, "connector.json", bytes(descriptor)));
                for (var file : files.entrySet())
                    sums.append(write(zip, file.getKey(), Files.newInputStream(file.getValue())));
                write(zip, "SHA256SUMS", bytes(sums.toString()));
            }
            Files.move(tmp, output, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }
}

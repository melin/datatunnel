package com.superior.datatunnel.cli;

import static com.superior.datatunnel.cli.SparkRuntime.require;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;
import java.util.jar.JarFile;
import org.apache.commons.compress.archivers.zip.ZipFile;

/** One catalog per Spark line. Only fully checked immutable directories can become active. */
final class PluginStore implements AutoCloseable {
    private final Path root;
    Runnable beforeSwitch = () -> {};
    private final JsonNode release;
    private final List<FileChannel> leases = new ArrayList<>();
    final Map<String, Path> selected = new TreeMap<>();

    PluginStore(Path base, JsonNode release) {
        this.release = release;
        root = base.toAbsolutePath().normalize().resolve(release.get("line").asText());
    }

    static String token(String s) {
        Request.check(s.matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,127}"));
        return s;
    }

    static boolean allowed(String s) {
        return Set.of("LICENSE", "SHA256SUMS", "connector.json", "connector.jar")
                        .contains(s)
                || s.matches("lib/[A-Za-z0-9][A-Za-z0-9_.-]*\\.jar");
    }

    static void unpack(Path input, Path stage) throws Exception {
        long left = 512L << 20;
        try (ZipFile zip = ZipFile.builder().setPath(input).get()) {
            var items = zip.getEntries();
            var names = new HashSet<String>();
            while (items.hasMoreElements()) {
                var entry = items.nextElement();
                String name = entry.getName();
                int kind = entry.getUnixMode() & 0170000;
                require(
                        allowed(name)
                                && names.add(name)
                                && names.size() <= 256
                                && (kind == 0 || kind == 0100000)
                                && !entry.isUnixSymlink()
                                && entry.getSize() >= 0
                                && entry.getSize() <= left,
                        "invalid archive");
                Path dest = stage.resolve(name);
                Files.createDirectories(dest.getParent());
                var crc = new java.util.zip.CRC32();
                try (var in = zip.getInputStream(entry);
                        var out = Files.newOutputStream(dest, StandardOpenOption.CREATE_NEW)) {
                    byte[] buffer = new byte[65536];
                    for (int n; (n = in.read(buffer)) != -1; ) {
                        left -= n;
                        require(left >= 0, "archive size");
                        crc.update(buffer, 0, n);
                        out.write(buffer, 0, n);
                    }
                }
                require(Files.size(dest) == entry.getSize() && crc.getValue() == entry.getCrc(), "corrupt entry");
            }
        }
    }

    ObjectNode verify(Path dir) throws Exception {
        require(
                !Files.isSymbolicLink(dir)
                        && dir.toRealPath().equals(dir.getParent().toRealPath().resolve(dir.getFileName())),
                "directory");
        var expected = new TreeSet<String>();
        try (var files = Files.walk(dir)) {
            for (Path f : files.toArray(Path[]::new)) {
                require(!Files.isSymbolicLink(f), "link");
                if (Files.isDirectory(f)) continue;
                String name = dir.relativize(f).toString();
                require(allowed(name) && Files.isRegularFile(f), "unexpected file");
                expected.add(name);
            }
        }
        require(
                expected.containsAll(List.of("connector.jar", "connector.json", "LICENSE", "SHA256SUMS")),
                "incomplete");
        expected.remove("SHA256SUMS");
        require(
                Files.size(dir.resolve("SHA256SUMS")) < 131072 && Files.size(dir.resolve("connector.json")) < 1048576,
                "metadata");
        for (String row : Files.readAllLines(dir.resolve("SHA256SUMS"))) {
            require(
                    row.matches("[0-9a-f]{64}  .+")
                            && expected.remove(row.substring(66))
                            && SparkRuntime.sha(dir.resolve(row.substring(66))).equals(row.substring(0, 64)),
                    "checksum");
        }
        require(expected.isEmpty(), "missing digest");
        for (Path file : SparkRuntime.jars(dir)) ModulePlan.validate(file);
        var d = Request.read(dir.resolve("connector.json"));
        for (String key : List.of("module", "version")) {
            require(d.path(key).isTextual(), "descriptor");
            token(d.get(key).asText());
        }
        require(
                d.path("format").asInt() == 1
                        && d.path("core").equals(release.path("version"))
                        && d.path("spark").equals(release.path("line"))
                        && release.path("scala")
                                .asText()
                                .startsWith(d.path("scala").asText() + ".")
                        && d.path("scala").asText().matches("2\\.1[23]"),
                "compatibility");
        var services = Request.JSON.createObjectNode();
        try (var jar = new JarFile(dir.resolve("connector.jar").toFile())) {
            for (String direction : List.of("Source", "Sink")) {
                var entry = jar.getJarEntry("META-INF/services/com.superior.datatunnel.api.DataTunnel" + direction);
                if (entry == null) continue;
                try (var reader = new BufferedReader(
                        new InputStreamReader(jar.getInputStream(entry), java.nio.charset.StandardCharsets.UTF_8))) {
                    for (String line; (line = reader.readLine()) != null; ) {
                        String mapping = line.split("#", 2)[0].trim();
                        if (mapping.isEmpty()) continue;
                        String[] pair = mapping.split("=", 2);
                        require(pair.length == 2, "SPI");
                        String key = direction.toLowerCase(Locale.ROOT) + "."
                                + token(pair[0].trim()).toLowerCase(Locale.ROOT);
                        String type = pair[1].trim();
                        require(
                                !services.has(key) && jar.getEntry(type.replace('.', '/') + ".class") != null,
                                "provider");
                        services.put(key, type);
                    }
                }
            }
        }
        require(!services.isEmpty() && services.equals(d.get("services")), "SPI descriptor");
        return d;
    }

    Path version(String module, String version) throws IOException {
        Path parent = root.resolve(token(module));
        require(!Files.isSymbolicLink(parent), "module link");
        return parent.resolve(token(version));
    }

    ObjectNode inspect(String module, String version) throws Exception {
        var d = verify(version(module, version));
        require(
                d.path("module").asText().equals(module)
                        && d.path("version").asText().equals(version),
                "identity");
        return d;
    }

    static void delete(Path dir) throws IOException {
        try (var files = Files.walk(dir)) {
            for (Path p : files.sorted(Comparator.reverseOrder()).toArray(Path[]::new)) Files.delete(p);
        }
    }

    ObjectNode install(Path zip) throws Exception {
        Path tmp = Files.createTempDirectory(root, ".install-");
        try {
            unpack(zip, tmp);
            var d = verify(tmp);
            Path target = version(d.get("module").asText(), d.get("version").asText());
            Files.createDirectories(target.getParent());
            require(!Files.exists(target, LinkOption.NOFOLLOW_LINKS), "already installed");
            Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE);
            return d;
        } finally {
            if (Files.exists(tmp)) delete(tmp);
        }
    }

    ObjectNode access(List<String> args) throws Exception {
        var result = Request.JSON.createObjectNode().put("state", "SUCCEEDED");
        if (args.isEmpty() && !Files.exists(root)) return result;
        Files.createDirectories(root);
        require(!Files.isSymbolicLink(root), "store link");
        try (var channel = FileChannel.open(
                        root.resolve(".lock"),
                        StandardOpenOption.WRITE,
                        StandardOpenOption.CREATE,
                        LinkOption.NOFOLLOW_LINKS);
                var lock = channel.lock()) {
            Path pointer = root.resolve("active.json");
            require(!Files.isSymbolicLink(pointer), "pointer link");
            var active = Files.exists(pointer) ? Request.read(pointer) : Request.JSON.createObjectNode();
            if (args.isEmpty()) {
                var keys = active.fieldNames();
                while (keys.hasNext()) {
                    String name = keys.next(),
                            v = active.get(name).path("current").asText();
                    inspect(name, v);
                    Path dir = version(name, v);
                    var lease = FileChannel.open(dir.resolve("SHA256SUMS"), StandardOpenOption.READ);
                    leases.add(lease);
                    lease.lock(0, Long.MAX_VALUE, true);
                    selected.put(name, dir);
                }
                return result;
            }
            String action = args.get(0);
            if (action.equals("install")) {
                Request.check(args.size() == 2);
                result.set("descriptor", install(Path.of(args.get(1))));
                return result;
            }
            Request.check(args.size() >= 2 && args.size() <= 3);
            String module = token(args.get(1));
            var state = active.path(module);
            String current = state.path("current").asText("");
            if (action.equals("versions")) {
                Request.check(args.size() == 2);
                var versions = result.putArray("versions");
                try (var dirs = Files.list(version(module, "x").getParent())) {
                    dirs.filter(p -> Files.isDirectory(p, LinkOption.NOFOLLOW_LINKS))
                            .sorted()
                            .forEach(p -> versions.add(p.getFileName().toString()));
                }
                return result.put("current", current);
            }
            String v = args.size() == 3 ? token(args.get(2)) : current;
            if (action.equals("rollback")) {
                Request.check(args.size() == 2);
                v = state.path("previous").asText("");
            }
            var d = inspect(module, v);
            Path dir = version(module, v);
            switch (action) {
                case "verify":
                case "info":
                    result.set("descriptor", d);
                    break;
                case "remove":
                    Request.check(args.size() == 3);
                    require(!v.equals(current), "active");
                    Path trash = root.resolve(".trash-" + UUID.randomUUID());
                    try (var file = FileChannel.open(dir.resolve("SHA256SUMS"), StandardOpenOption.WRITE);
                            var exclusive = file.tryLock()) {
                        require(exclusive != null, "in use");
                        Files.move(dir, trash, StandardCopyOption.ATOMIC_MOVE);
                    }
                    delete(trash);
                    break;
                case "activate":
                case "rollback":
                    Request.check(action.equals("rollback") || args.size() == 3);
                    require(!current.equals(v), "already active");
                    active.putObject(module).put("current", v).put("previous", current);
                    Path tmp = Files.createTempFile(root, ".active-", ".tmp");
                    try {
                        Request.JSON.writeValue(tmp.toFile(), active);
                        beforeSwitch.run();
                        Files.move(tmp, pointer, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                    } finally {
                        Files.deleteIfExists(tmp);
                    }
                    break;
                default:
                    throw new IllegalArgumentException();
            }
            return result.put("module", module).put("version", v);
        }
    }

    @Override
    public void close() throws IOException {
        for (var lease : leases) lease.close();
    }
}

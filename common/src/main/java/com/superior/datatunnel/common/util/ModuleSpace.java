package com.superior.datatunnel.common.util;

import com.superior.datatunnel.api.ConnectorProvider;
import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.jar.JarFile;
import org.apache.spark.SparkFiles;

/** Shared API types stay on the parent. No module can see another module's private URLs. */
public final class ModuleSpace implements AutoCloseable {
    private static final ThreadLocal<ModuleSpace> CURRENT = new ThreadLocal<>();

    private final ModuleSpace previous = CURRENT.get();

    private final Map<String, Loader> loaders = new TreeMap<>();

    private final Map<String, Class<?>> bindings = new HashMap<>();

    private final List<ConnectorProvider> providers = new ArrayList<>();

    private static final class Loader extends URLClassLoader {
        Loader(URL[] urls) {
            super(urls, ConnectorProvider.class.getClassLoader());
        }

        @Override
        protected synchronized Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (name.matches(
                    "(java|javax|scala|org\\.apache\\.(spark|hadoop|logging)|org\\.slf4j|com\\.superior\\.datatunnel\\.(api|sdk|common|core))\\..*")) {
                return super.loadClass(name, resolve);
            }
            Class<?> loaded = findLoadedClass(name);
            if (loaded == null) {
                try {
                    loaded = findClass(name);
                } catch (ClassNotFoundException absent) {
                    return super.loadClass(name, resolve);
                }
            }
            if (resolve) {
                resolveClass(loaded);
            }
            return loaded;
        }

        @Override
        public Enumeration<URL> getResources(String name) throws IOException {
            if (name.equals("META-INF/services/" + ConnectorProvider.class.getName())) {
                return findResources(name);
            }
            return super.getResources(name);
        }
    }

    public static ModuleSpace open(String refs) {
        var space = new ModuleSpace();
        try {
            if (!refs.isEmpty()) {
                space.load(refs);
            }
            CURRENT.set(space);
            return space;
        } catch (Exception | LinkageError | ServiceConfigurationError error) {
            space.close();
            throw new IllegalStateException("Module initialization failed", error);
        }
    }

    private void load(String refs) throws Exception {
        var urls = new TreeMap<String, List<URL>>();
        for (String ref : refs.split(",")) {
            if (!ref.matches("[A-Za-z0-9_.-]+:[a-f0-9]{64}")) {
                throw new IOException("invalid reference");
            }
            String[] pair = ref.split(":");
            Path file = Path.of(SparkFiles.get("dt-" + pair[0] + "-" + pair[1] + ".jar"));
            var hash = java.security.MessageDigest.getInstance("SHA-256");
            try (var in = Files.newInputStream(file)) {
                in.transferTo(new java.security.DigestOutputStream(OutputStream.nullOutputStream(), hash));
            }
            if (!String.format("%064x", new java.math.BigInteger(1, hash.digest()))
                    .equals(pair[1])) {
                throw new IOException("module digest");
            }
            urls.computeIfAbsent(pair[0], k -> new ArrayList<>())
                    .add(file.toUri().toURL());
        }
        for (var entry : urls.entrySet()) {
            var loader = new Loader(entry.getValue().toArray(URL[]::new));
            loaders.put(entry.getKey(), loader);
            ServiceLoader.load(ConnectorProvider.class, loader).forEach(providers::add);
            try (var jar = new JarFile(Path.of(entry.getValue().get(0).toURI()).toFile())) {
                for (String direction : List.of("Source", "Sink")) {
                    String type = "com.superior.datatunnel.api.DataTunnel" + direction;
                    var spi = jar.getEntry("META-INF/services/" + type);
                    if (spi == null) {
                        continue;
                    }
                    try (var reader = new BufferedReader(
                            new InputStreamReader(jar.getInputStream(spi), java.nio.charset.StandardCharsets.UTF_8))) {
                        for (String line; (line = reader.readLine()) != null; ) {
                            String[] kv = line.split("#", 2)[0].split("=", 2);
                            if (kv.length != 2) {
                                continue;
                            }
                            String key = type + ":" + kv[0].trim().toLowerCase(Locale.ROOT);
                            Class<?> impl = loader.loadClass(kv[1].trim()).asSubclass(Class.forName(type));
                            if (impl.getClassLoader() != loader || bindings.putIfAbsent(key, impl) != null) {
                                throw new IOException("provider collision");
                            }
                        }
                    }
                }
            }
        }
    }

    static Iterable<ConnectorProvider> combined() {
        var all = new ArrayList<ConnectorProvider>();
        ServiceLoader.load(ConnectorProvider.class).forEach(all::add);
        if (CURRENT.get() != null) {
            all.addAll(CURRENT.get().providers);
        }
        return all;
    }

    static void add(Class<?> type, Map<String, String> origins) {
        if (CURRENT.get() == null) {
            return;
        }
        String prefix = type.getName() + ":";
        CURRENT.get().bindings.forEach((key, c) -> {
            if (key.startsWith(prefix)
                    && origins.putIfAbsent(
                                    key.substring(prefix.length()),
                                    c.getProtectionDomain()
                                            .getCodeSource()
                                            .getLocation()
                                            .toString())
                            != null) {
                throw new IllegalArgumentException("duplicate module service");
            }
        });
    }

    static <T> T instance(Class<T> type, String name) {
        if (CURRENT.get() == null) {
            return null;
        }
        var c = CURRENT.get().bindings.get(type.getName() + ":" + name);
        if (c == null) {
            return null;
        }
        try {
            return type.cast(c.getConstructor().newInstance());
        } catch (ReflectiveOperationException error) {
            throw new IllegalStateException(error);
        }
    }

    public static Map<String, String> origins() {
        var result = new TreeMap<String, String>();
        if (CURRENT.get() != null) {
            CURRENT.get()
                    .bindings
                    .forEach((name, c) -> result.put(
                            name,
                            Path.of(c.getProtectionDomain()
                                            .getCodeSource()
                                            .getLocation()
                                            .getPath())
                                    .getFileName()
                                    .toString()));
        }
        return result;
    }

    @Override
    public void close() {
        if (previous == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(previous);
        }
        for (var loader : loaders.values()) {
            try {
                loader.close();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}

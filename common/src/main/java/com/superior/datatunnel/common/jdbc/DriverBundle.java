package com.superior.datatunnel.common.jdbc;

import java.io.IOException;
import java.io.Serializable;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.SQLException;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.jar.JarFile;
import org.apache.spark.SparkContext;
import org.apache.spark.SparkFiles;

/** Only file names and checksums travel with the task. The driver never enters Spark's class path. */
public final class DriverBundle implements Serializable {
    private final String driver;

    private final Map<String, String> manifest = new LinkedHashMap<>();

    private DriverBundle(String driver) {
        this.driver = driver;
    }

    private static String digest(Path file) throws IOException {
        try (var input = Files.newInputStream(file)) {
            var hash = MessageDigest.getInstance("SHA-256");
            byte[] buffer = new byte[65536];
            int length;
            while ((length = input.read(buffer)) != -1) {
                hash.update(buffer, 0, length);
            }
            return Base64.getEncoder().encodeToString(hash.digest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    public static DriverBundle distribute(SparkContext context, String driver, Path... files) throws Exception {
        var bundle = new DriverBundle(driver);
        var classes = new java.util.HashSet<String>();
        for (Path file : files) {
            String name = file.getFileName().toString();
            if (!Files.isRegularFile(file)) {
                throw new IOException("Missing JDBC driver file " + name);
            }
            if (bundle.manifest.putIfAbsent(name, digest(file)) != null) {
                throw new IOException("Duplicate driver file " + name);
            }
            try (var jar = new JarFile(file.toFile())) {
                if (name.matches(".*_2[.](12|13).*")
                        || jar.stream()
                                .anyMatch(e -> e.getName().startsWith("scala/")
                                        || e.getName().startsWith("org/apache/spark/")
                                        || e.getName().startsWith("com/superior/datatunnel/"))) {
                    throw new IOException("Scala/Spark/API conflict in " + name);
                }
                if (jar.stream()
                        .map(java.util.jar.JarEntry::getName)
                        .anyMatch(n -> n.endsWith(".class") && !n.endsWith("module-info.class") && !classes.add(n))) {
                    throw new IOException("Duplicate driver class in " + name);
                }
            }
        }
        bundle.use(files, null, null, null);
        for (Path file : files) {
            context.addFile(file.toUri().toString());
        }
        return bundle;
    }

    @FunctionalInterface
    public interface Work<T> {
        T apply(Connection connection) throws Exception;
    }

    public <T> T withConnection(String url, Properties properties, Work<T> work) throws Exception {
        var paths = manifest.keySet().stream()
                .map(name -> Path.of(SparkFiles.get(name)))
                .toArray(Path[]::new);
        for (Path file : paths) {
            if (!manifest.get(file.getFileName().toString()).equals(digest(file))) {
                throw new IOException("JDBC driver checksum mismatch " + file.getFileName());
            }
        }
        return use(paths, url, properties, java.util.Objects.requireNonNull(work));
    }

    private <T> T use(Path[] files, String url, Properties properties, Work<T> work) throws Exception {
        var urls = new URL[files.length + 1];
        urls[0] = DriverCleanup.class.getProtectionDomain().getCodeSource().getLocation();
        for (int i = 0; i < files.length; i++) {
            urls[i + 1] = files[i].toUri().toURL();
        }
        try (var loader = new URLClassLoader(urls, ClassLoader.getPlatformClassLoader())) {
            var cleanup = (Runnable) loader.loadClass(DriverCleanup.class.getName())
                    .getConstructor()
                    .newInstance();
            try {
                var instance = loader.loadClass(driver)
                        .asSubclass(Driver.class)
                        .getConstructor()
                        .newInstance();
                if (work == null) {
                    return null;
                }
                try (var connection = instance.connect(url, properties)) {
                    if (connection == null) {
                        throw new SQLException("JDBC URL rejected by " + driver);
                    }
                    return work.apply(connection);
                }
            } catch (ReflectiveOperationException | LinkageError missing) {
                throw new IOException("Missing JDBC driver or dependency " + driver, missing);
            } finally {
                cleanup.run();
            }
        }
    }
}

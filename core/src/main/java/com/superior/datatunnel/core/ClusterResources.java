package com.superior.datatunnel.core;

import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import org.apache.spark.SparkFiles;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;

/** Check actual localized bytes before any user statement is allowed to run. */
final class ClusterResources {
    private ClusterResources() {}

    static void verify(String manifest) throws Exception {
        if (manifest.isEmpty()) {
            return;
        }
        for (String entry : manifest.split(",")) {
            String[] parts = entry.split(":", 3);
            Path file = Path.of(SparkFiles.get(parts[2]));
            if (parts[0].equals("jar") && !Files.isRegularFile(file)) {
                for (ClassLoader loader = Thread.currentThread().getContextClassLoader();
                        loader != null;
                        loader = loader.getParent()) {
                    if (loader instanceof URLClassLoader) {
                        for (URL url : ((URLClassLoader) loader).getURLs()) {
                            if (url.getProtocol().equals("file")
                                    && Path.of(url.toURI())
                                            .getFileName()
                                            .toString()
                                            .equals(parts[2])) {
                                file = Path.of(url.toURI());
                            }
                        }
                    }
                }
            }
            MessageDigest hash = MessageDigest.getInstance("SHA-256");
            try (var in = new java.security.DigestInputStream(Files.newInputStream(file), hash)) {
                in.transferTo(OutputStream.nullOutputStream());
            }
            if (!String.format("%064x", new java.math.BigInteger(1, hash.digest()))
                    .equals(parts[1])) {
                throw new IOException("Resource mismatch");
            }
        }
    }

    static void check(SparkSession session, Path report) throws Exception {
        var context = session.sparkContext();
        if (context.isLocal()) {
            return;
        }
        Path pending = report.resolveSibling("application.tmp");
        Files.writeString(pending, context.applicationId());
        Files.move(pending, report.resolveSibling("application"), StandardCopyOption.ATOMIC_MOVE);
        String manifest = context.getConf().get("spark.datatunnel.resources", "");
        String plugins = context.getConf().get("spark.datatunnel.modules", "");
        verify(manifest);
        if (!manifest.isEmpty() || !plugins.isEmpty()) {
            JavaSparkContext.fromSparkContext(context)
                    .parallelize(List.of(1), 1)
                    .foreach(value -> {
                        verify(manifest);
                        try (var scope = com.superior.datatunnel.common.util.ModuleSpace.open(plugins)) {
                            // Opening the module checks every private JAR against the submission digest.
                        }
                    });
        }
    }
}

package com.superior.datatunnel.core;

import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.spark.SparkFiles;
import org.apache.spark.sql.SparkSession;

/** Only the driver has the empty fixture. An executor must reject it. */
public final class ResourceProbe {
    public static void main(String[] args) throws Exception {
        String manifest = "file:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855:driver-only";
        try (var session = SparkSession.builder().config("spark.datatunnel.resources", manifest)
                .config("spark.task.maxFailures", "1").getOrCreate()) {
            if (session.sparkContext().isLocal()) throw new AssertionError("Need separate executor");
            Files.createFile(Path.of(SparkFiles.get("driver-only")));
            ClusterResources.verify(manifest);
            try {
                ClusterResources.check(session, Path.of("result"));
                throw new AssertionError("Missing executor file accepted");
            } catch (Exception failure) {
                if (!failure.toString().contains("NoSuchFileException") ||
                        !failure.toString().contains("driver-only")) throw failure;
                System.out.println("Missing executor resource rejected");
            }
        }
    }
}

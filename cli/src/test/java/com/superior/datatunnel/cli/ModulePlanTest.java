package com.superior.datatunnel.cli;

import java.io.IOException;
import java.nio.file.Files;
import java.util.List;
import java.util.jar.*;
import org.junit.Test;

public class ModulePlanTest {
    @Test
    public void sharedClassesAndNativeLibrariesCannotOverrideTheHost() throws Exception {
        for (String name : List.of(
                "org/apache/spark/SparkContext.class",
                "scala/Option.class",
                "META-INF/versions/17/com/superior/datatunnel/api/ConnectorProvider.class",
                "lib/native.so")) {
            var file = Files.createTempFile("conflict-", ".jar");
            try {
                try (var jar = new JarOutputStream(Files.newOutputStream(file))) {
                    jar.putNextEntry(new JarEntry(name));
                    jar.closeEntry();
                }
                try {
                    ModulePlan.validate(file);
                    throw new AssertionError(name);
                } catch (IOException expected) {
                }
            } finally {
                Files.delete(file);
            }
        }
    }
}

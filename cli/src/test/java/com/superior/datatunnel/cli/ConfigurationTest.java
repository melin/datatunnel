package com.superior.datatunnel.cli;

import static org.junit.Assert.*;

import java.nio.file.*;
import java.util.List;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ConfigurationTest {
    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void precedenceAndDuplicates() throws Exception {
        Main main = new Main();
        main.confDir = tmp.getRoot().toPath();
        Files.writeString(
                main.confDir.resolve("datatunnel-defaults.conf"), "spark.master=local[1]\nspark.app.name=default");
        main.properties =
                Files.writeString(main.confDir.resolve("override"), "spark.master=local[2]\nspark.app.name=test");
        main.flags.addAll(List.of("--master", "local[3]"));
        main.settings.apply(main);
        assertEquals("local[3]", main.settings.values.get("spark.master"));
        assertEquals("test", main.settings.values.get("spark.app.name"));
        assertFalse(main.settings.sources.containsValue("test"));
        for (String text : List.of("spark.master=x\nspark.master=y", "spark.sql.password=sentinel", "unknown=x")) {
            Files.writeString(main.properties, text);
            assertThrows(IllegalArgumentException.class, () -> main.settings.layer(main.properties, "file"));
        }
        main.flags.addAll(List.of("--master", "a"));
        main.properties = null;
        assertThrows(IllegalArgumentException.class, () -> main.settings.apply(main));
    }

    @Test
    public void replaceWholeConnection() throws Exception {
        Main main = new Main();
        main.words = List.of("validate");
        Path dir = tmp.getRoot().toPath();
        main.config = Files.writeString(dir.resolve("job"), "{}");
        main.profile = "test";
        main.bindings = Files.writeString(
                dir.resolve("connections.json"),
                "{\"connections\":{\"db\":{\"type\":\"jdbc\",\"url\":\"jdbc:old\",\"password\":\"${env.PATH}\"}}}");
        Files.writeString(
                dir.resolve("test.json"),
                "{\"connections\":{\"db\":{\"type\":\"jdbc\",\"url\":\"jdbc:new\"}},\"param\":{\"id\":\"1\"}}");
        main.params.add("id=2");
        var request = Request.build(main);
        assertFalse(request.at("/connections/db").has("password"));
        assertEquals("2", request.at("/param/id").asText());
        for (String v : List.of("sentinel", "${env.DT_MISSING_998}")) {
            Files.writeString(main.bindings, Files.readString(main.bindings).replace("${env.PATH}", v));
            assertThrows(IllegalArgumentException.class, () -> Request.build(main));
            Files.writeString(main.bindings, Files.readString(main.bindings).replace(v, "${env.PATH}"));
        }
    }
}

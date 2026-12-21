package com.superior.datatunnel.cli;

import static org.junit.Assert.*;

import java.nio.file.*;
import java.util.*;
import org.junit.*;
import org.junit.rules.TemporaryFolder;

public class TerminalClientTest {
    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void keepsOnlyRecentSafeEntries() throws Exception {
        var entries = new ArrayList<String>();
        for (int i = 0; i < 1005; i++) entries.add("SELECT " + i + ";");
        entries.addAll(List.of(
                "SET password=private",
                "SELECT 'literal'",
                "SET token=abc",
                "SELECT 1;\nSET secret=abc",
                "connect jdbc:test"));
        Path path = tmp.getRoot().toPath().resolve("history");
        TerminalClient.save(path, entries);
        var recent = Files.readAllLines(path);
        assertEquals(entries.subList(5, 1005), recent);
        var link = Files.createSymbolicLink(path.resolveSibling("link"), path);
        assertThrows(java.io.IOException.class, () -> TerminalClient.save(link, entries));
    }
}

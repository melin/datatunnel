package com.superior.datatunnel.cli;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.*;
import org.jline.reader.*;
import org.jline.reader.impl.completer.StringsCompleter;
import org.jline.terminal.*;

final class TerminalClient {
    private static final String HELP = "HELP EXIT QUIT CLEAR HISTORY SOURCE file.sql SHOW CONNECTORS";
    private static final List<String> WORDS = List.of(
            "SELECT",
            "FROM",
            "WHERE",
            "INSERT",
            "CREATE",
            "DATATUNNEL",
            "SOURCE",
            "SINK",
            "OPTIONS",
            "HELP",
            "EXIT",
            "QUIT",
            "HISTORY",
            "SHOW",
            "CONNECTORS",
            "CLEAR",
            "tableName",
            "columns",
            "numRows",
            "url",
            "path",
            "format",
            "partitionColumn",
            "batchSize");

    static boolean safe(String line) {
        return !Configuration.sensitive(line)
                && !line.matches("(?is).*(jdbc:|://|user\\s*=|\\$\\{|['\"\\p{Cntrl}]|--|/\\*).*");
    }

    static void save(Path file, Collection<String> history) throws IOException {
        Path dir = file.getParent();
        if (Files.isSymbolicLink(dir) || Files.isSymbolicLink(file)) throw new IOException();
        Files.createDirectories(dir);
        Path tmp = Files.createTempFile(
                dir,
                "history-",
                ".tmp",
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        try {
            var entries = new ArrayDeque<String>();
            for (String item : history)
                if (safe(item)) {
                    entries.add(item);
                    if (entries.size() > 1000) entries.removeFirst();
                }
            Files.write(tmp, entries);
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    static ObjectNode run(Process process, Path report, ObjectNode request, Set<String> names, boolean persist)
            throws Exception {
        Path file = Path.of(System.getProperty("user.home"), ".datatunnel", "history");
        var words = new TreeSet<>(WORDS);
        words.addAll(names);
        try (var term = TerminalBuilder.builder().system(true).dumb(false).build();
                var writer =
                        new BufferedWriter(new OutputStreamWriter(process.getOutputStream(), StandardCharsets.UTF_8))) {
            // Keep Ctrl+C in JLine rather than signalling the entire process group.
            var attributes = term.getAttributes();
            attributes.setLocalFlag(Attributes.LocalFlag.ISIG, false);
            term.setAttributes(attributes);
            var reader = LineReaderBuilder.builder()
                    .terminal(term)
                    .completer(new StringsCompleter(words))
                    .option(LineReader.Option.DISABLE_EVENT_EXPANSION, true)
                    .option(LineReader.Option.CASE_INSENSITIVE, true)
                    .variable(LineReader.HISTORY_SIZE, 1000)
                    .build();
            reader.getKeyMaps()
                    .get(LineReader.MAIN)
                    .bind(
                            (Widget) () -> {
                                throw new UserInterruptException("");
                            },
                            "\003");
            var history = reader.getHistory();
            if (persist && Files.exists(file)) {
                Request.check(!Files.isSymbolicLink(file) && !Files.isSymbolicLink(file.getParent()));
                try (var input = Files.lines(file)) {
                    input.filter(TerminalClient::safe).forEach(history::add);
                }
            }
            var script = new StringBuilder();
            reader.setVariable(LineReader.DISABLE_HISTORY, true);
            System.out.println("DataTunnel SQL  |  HELP");
            while (true) {
                String line;
                try {
                    line = reader.readLine(script.length() == 0 ? "dt> " : "...> ");
                } catch (UserInterruptException interrupted) {
                    script.setLength(0);
                    continue;
                } catch (EndOfFileException done) {
                    break;
                }
                String text = line.trim();
                if (text.isEmpty()) continue;
                boolean source = false;
                if (script.length() == 0) {
                    String cmd = text.replaceFirst(";$", "").trim();
                    switch (cmd.toUpperCase(Locale.ROOT)) {
                        case "QUIT":
                        case "EXIT":
                            line = null;
                            break;
                        case "HELP":
                            System.out.println(HELP);
                            continue;
                        case "SHOW CONNECTORS":
                            System.out.println(String.join(", ", names));
                            continue;
                        case "CLEAR":
                            term.puts(org.jline.utils.InfoCmp.Capability.clear_screen);
                            term.flush();
                            continue;
                        case "HISTORY":
                            history.forEach(e -> System.out.println(e.line()));
                            continue;
                        default:
                            if (cmd.regionMatches(true, 0, "SOURCE ", 0, 7)) {
                                try {
                                    line = Files.readString(
                                            Path.of(cmd.substring(7).trim()));
                                    source = true;
                                } catch (IOException | InvalidPathException invalid) {
                                    System.err.println("DT-ARG SOURCE");
                                    continue;
                                }
                            }
                    }
                    if (line == null) break;
                }
                script.append(line).append('\n');
                if (!source && !text.endsWith(";")) continue;
                String sql = script.toString().trim();
                script.setLength(0);
                if (safe(sql) && !source) {
                    reader.setVariable(LineReader.DISABLE_HISTORY, false);
                    history.add(sql);
                    reader.setVariable(LineReader.DISABLE_HISTORY, true);
                }
                var result = submit(term, writer, process, report, request.put("input", sql));
                String output = result.path("output").asText();
                if (!output.isEmpty()) System.out.println(output);
                if (!result.path("state").asText().equals("SUCCEEDED")) {
                    result.remove("output");
                    System.err.println(result);
                }
            }
            if (persist) {
                var entries = new ArrayList<String>();
                history.forEach(e -> entries.add(e.line()));
                save(file, entries);
            }
        }
        if (process.waitFor() != 0) throw new IOException();
        return Request.JSON.createObjectNode().put("state", "SUCCEEDED");
    }

    private static ObjectNode submit(Terminal term, Writer writer, Process job, Path report, ObjectNode request)
            throws Exception {
        Path cancel = report.resolveSibling("cancel");
        Files.deleteIfExists(cancel);
        var original = term.enterRawMode();
        try {
            var raw = term.getAttributes();
            raw.setLocalFlag(Attributes.LocalFlag.ISIG, false);
            term.setAttributes(raw);
            writer.write(request.toString() + "\n");
            writer.flush();
            while (!Files.exists(report)) {
                if (!job.isAlive()) throw new IOException();
                if (term.reader().read(80) == 3) Files.writeString(cancel, "cancel");
            }
            var reply = Request.read(report);
            Files.delete(report);
            return reply;
        } finally {
            term.setAttributes(original);
        }
    }
}

package com.superior.datatunnel.core;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import java.util.stream.Collectors;
import org.apache.spark.sql.SparkSession;

/** Split only at top-level delimiters. Spark retains ownership of statement syntax. */
final class SqlScriptExecutor {
    private static final ObjectMapper JSON = new ObjectMapper();

    private SqlScriptExecutor() {}

    static ObjectNode execute(SparkSession session, JsonNode request, Queue<String> logs) {
        var reply = JSON.createObjectNode().put("state", "SUCCEEDED");
        String text = request.path("input").asText().replace("\r\n", "\n").replace('\r', '\n');
        int start = 0, line = 1, first = 0, count = 0, depth = 0;
        char quote = 0;
        boolean comment = false;
        var lines = new ArrayList<String>();
        String format = request.path("format").asText("table");
        logs.clear();
        for (int i = 0; i <= text.length(); i++) {
            boolean end = i == text.length();
            char c = end ? ';' : text.charAt(i);
            char next = i + 1 < text.length() ? text.charAt(i + 1) : 0;
            if (c == '\n') {
                line++;
            }
            if (!end) {
                if (comment) {
                    comment = c != '\n';
                    continue;
                }
                if (quote != 0) {
                    if (c == '\\' && next != 0) {
                        i++;
                        if (next == '\n') {
                            line++;
                        }
                    } else if (c == quote) {
                        if (next == quote) {
                            i++;
                        } else {
                            quote = 0;
                        }
                    }
                    continue;
                }
                if (c == '/' && next == '*') {
                    depth++;
                    i++;
                    continue;
                }
                if (depth > 0) {
                    if (c == '*' && next == '/') {
                        depth--;
                        i++;
                    }
                    continue;
                }
                if (c == '-' && next == '-') {
                    comment = true;
                    i++;
                    continue;
                }
                if (c != ';') {
                    if (first == 0 && !Character.isWhitespace(c)) {
                        first = line;
                    }
                    if (c == '\'' || c == '"' || c == '`') {
                        quote = c;
                    }
                    continue;
                }
            }
            if (first != 0 || depth > 0) {
                count++;
                try {
                    if (depth != 0 || quote != 0) {
                        throw new IllegalArgumentException();
                    }
                    String sql = text.substring(start, i).trim();
                    var frame = session.sql(sql);
                    var rows = frame.takeAsList(request.path("limit").asInt(100));
                    session.sparkContext().listenerBus().waitUntilEmpty(10000);
                    String log;
                    while ((log = logs.poll()) != null) {
                        lines.add(format.equals("json") ? JSON.writeValueAsString(Map.of("log", log)) : log);
                    }
                    String[] names = frame.columns();
                    if (names.length > 0 && (format.equals("csv") || format.equals("table"))) {
                        lines.add(join(names, format));
                    }
                    int width = request.path("truncate").asInt(50);
                    for (var row : rows) {
                        String[] fields = new String[names.length];
                        var object = JSON.createObjectNode();
                        for (int j = 0; j < names.length; j++) {
                            String v = String.valueOf(row.get(j));
                            if (width > 0 && v.codePointCount(0, v.length()) > width) {
                                v = v.substring(0, v.offsetByCodePoints(0, width));
                            }
                            fields[j] = v;
                            if (row.isNullAt(j)) {
                                object.putNull(names[j]);
                            } else {
                                object.put(names[j], v);
                            }
                        }
                        if (format.equals("json")) {
                            lines.add(object.toString());
                        } else if (format.equals("vertical")) {
                            lines.add("---");
                            for (int j = 0; j < names.length; j++) {
                                lines.add(names[j] + ": " + fields[j]);
                            }
                        } else {
                            lines.add(join(fields, format));
                        }
                    }
                } catch (Exception e) {
                    reply.put("state", "FAILED")
                            .put("errorCode", "DT-RUN")
                            .put("statement", count)
                            .put("line", first == 0 ? line : first);
                    break;
                }
            }
            first = 0;
            start = i + 1;
        }
        if (count == 0) {
            reply.put("state", "INVALID").put("errorCode", "DT-ARG");
        }
        return reply.put(
                "output",
                request.path("quiet").asBoolean()
                        ? ""
                        : format.equals("json") ? "[" + String.join(",", lines) + "]" : String.join("\n", lines));
    }

    private static String join(String[] values, String format) {
        if (format.equals("csv")) {
            return Arrays.stream(values)
                    .map(v -> "\"" + v.replace("\"", "\"\"") + "\"")
                    .collect(Collectors.joining(","));
        }
        return "| " + String.join(" | ", values) + " |";
    }
}

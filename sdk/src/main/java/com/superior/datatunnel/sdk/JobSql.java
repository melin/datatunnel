package com.superior.datatunnel.sdk;

import java.math.BigDecimal;
import java.util.*;
import java.util.regex.*;

/** Parser for the versioned full-copy form. Legacy commands stay with the Spark parser. */
public final class JobSql {
    private static final Pattern TOKEN = Pattern.compile(
            "[a-zA-Z_][a-zA-Z_0-9]*|-?[0-9]+(?:\\.[0-9]+)?|[()=,;\\[\\]]|'(?:''|[^'])*'|\"(?:\"\"|[^\"])*\"");
    private final String input;
    private int offset;
    private String token;
    private int start;

    private JobSql(String input) {
        this.input = input;
        advance();
    }

    private IllegalArgumentException error(String message) {
        return new IllegalArgumentException("SQL offset " + start + ": " + message);
    }

    private void advance() {
        while (offset < input.length()) {
            if (Character.isWhitespace(input.charAt(offset))) {
                offset++;
            } else if (input.startsWith("--", offset)) {
                while (offset < input.length() && input.charAt(offset) != '\n') offset++;
            } else if (input.startsWith("/*", offset)) {
                start = offset;
                int end = input.indexOf("*/", offset + 2);
                if (end < 0) throw error("expected */");
                offset = end + 2;
            } else {
                break;
            }
        }
        start = offset;
        if (offset == input.length()) {
            token = "";
            return;
        }
        Matcher match = TOKEN.matcher(input).region(offset, input.length());
        if (!match.lookingAt()) throw error("unexpected character");
        token = match.group();
        offset = match.end();
    }

    private boolean accept(String expected) {
        if (!expected.equalsIgnoreCase(token)) return false;
        advance();
        return true;
    }

    private void expect(String expected) {
        if (!accept(expected)) throw error("expected " + expected);
    }

    private String quoted() {
        if (!token.startsWith("'") && !token.startsWith("\"")) throw error("expected quoted string");
        String q = token.substring(0, 1);
        String result = token.substring(1, token.length() - 1).replace(q + q, q);
        advance();
        return result;
    }

    private Object value(int depth) {
        if (depth > 32) throw error("array nesting limit");
        if (accept("[")) {
            var list = new ArrayList<>();
            if (!accept("]")) {
                do {
                    list.add(value(depth + 1));
                } while (accept(","));
                expect("]");
            }
            return list;
        }
        if (accept("true")) return true;
        if (accept("false")) return false;
        if (token.matches("-?[0-9]+(?:\\.[0-9]+)?")) {
            String n = token;
            advance();
            if (n.contains(".")) return new BigDecimal(n);
            try {
                return Integer.valueOf(n);
            } catch (NumberFormatException e) {
                return new java.math.BigInteger(n);
            }
        }
        return quoted();
    }

    private Map<String, Object> options(String path) {
        expect("OPTIONS");
        expect("(");
        var out = new LinkedHashMap<String, Object>();
        var positions = new TreeMap<String, Integer>(String.CASE_INSENSITIVE_ORDER);
        if (!accept(")")) {
            do {
                if (!token.matches("[a-zA-Z_][a-zA-Z_0-9]*")) throw error("expected option name");
                String key = token;
                Integer first = positions.put(key, start);
                if (first != null) throw error(path + "." + key + " conflicts with SQL offset " + first);
                advance();
                expect("=");
                out.put(key, value(0));
            } while (accept(","));
            expect(")");
        }
        return out;
    }

    private String connector() {
        expect("(");
        String type = quoted();
        expect(")");
        return type;
    }

    public static DataTunnelJobSpec parse(String sql) {
        var p = new JobSql(sql);
        p.expect("DATATUNNEL");
        var options = p.options("options");
        Object id = options.remove("jobId");
        if (!(id instanceof String)) throw p.error("jobId requires string");
        var job = DataTunnelJobSpec.builder().jobId((String) id);
        options.forEach(job::option);
        p.expect("SOURCE");
        job.source(new SourceSpec(p.connector(), p.options("source.options")));
        int index = 0;
        while (p.accept("SINK")) job.sink(new SinkSpec(p.connector(), p.options("sinks[" + (index++) + "].options")));
        p.accept(";");
        if (!p.token.isEmpty()) throw p.error("trailing SQL");
        return job.build();
    }
}

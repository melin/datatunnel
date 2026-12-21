package com.superior.datatunnel.cli;

import static org.junit.Assert.*;

import org.junit.Test;

public final class ProtocolTest {
    @Test
    public void wireEncoding() throws Exception {
        var input = Request.JSON
                .createObjectNode()
                .put("😃", "你好\n\t")
                .put("\ue000", " \" ")
                .put("a", true);
        assertEquals(
                "{\"a\": true, \"\\ue000\": \" \\\" \", \"\\ud83d\\ude03\": \"\\u4f60\\u597d\\n\\t\"}",
                Request.encode(input));
        assertThrows(java.io.IOException.class, () -> Request.JSON.readTree("{\"x\":0,\"x\":1}"));
        assertThrows(java.io.IOException.class, () -> Request.JSON.readTree("{}{}"));
    }

    @Test
    public void failuresDoNotEchoInput() throws Exception {
        var input = Request.JSON
                .createObjectNode()
                .put("state", "FAILED")
                .put("errorCode", "private")
                .put("raw", "private");
        var result = Main.classify(input, "run");
        assertFalse(result.toString().contains("private"));
        assertFalse(result.get("retryable").asBoolean());
        assertEquals("DT-UNKNOWN", result.get("errorCode").asText());
    }
}

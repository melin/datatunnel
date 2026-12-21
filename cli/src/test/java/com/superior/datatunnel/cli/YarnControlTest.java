package com.superior.datatunnel.cli;

import static org.junit.Assert.*;

import java.util.List;
import org.junit.Test;

public class YarnControlTest {
    @Test
    public void distinguishesRequestFromOutcome() {
        String id = "application_123_0001";
        String key = "Application-Id : " + id;
        assertTrue(YarnControl.valid(id));
        assertFalse(YarnControl.valid(id + " --kill"));
        assertEquals("RUNNING", YarnControl.parse(id, List.of(key, "State : RUNNING", "Final-State : UNDEFINED")));
        assertEquals("CANCELLED", YarnControl.parse(id, List.of(key, "State : KILLED", "Final-State : KILLED")));
        assertEquals("SUCCEEDED", YarnControl.parse(id, List.of(key, "State : FINISHED", "Final-State : SUCCEEDED")));
        for (var lines : List.of(
                List.of(key, "State : FINISHED"),
                List.of(key, key, "State : FINISHED", "Final-State : SUCCEEDED"),
                List.of(key + "9", "State : FINISHED", "Final-State : SUCCEEDED"),
                List.of(key, "State : ACCEPTED", "Final-State : SUCCEEDED")))
            assertEquals("UNKNOWN", YarnControl.parse(id, lines));
    }
}

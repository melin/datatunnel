package com.superior.datatunnel.sdk;

import java.util.*;

public final class Schema {
    public final List<Field> fields;

    public Schema(List<Field> fields) {
        this.fields = List.copyOf(fields);
    }

    public static final class Field {
        public final String name, type;
        public final boolean nullable;

        public Field(String name, String type, boolean nullable) {
            this.name = SpecValues.text(name, "name");
            this.type = SpecValues.text(type, "type");
            this.nullable = nullable;
        }
    }
}

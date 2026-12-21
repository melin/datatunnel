package com.superior.datatunnel.common.util;

import com.gitee.melin.bee.core.extension.ExtensionLoader;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/** Discover Bee names without instantiating optional connectors or assuming both directions. */
final class LegacyConnectors<T> {
    private final Class<T> type;

    private final Map<String, String> origins = new HashMap<>();

    LegacyConnectors(Class<T> type) {
        this.type = type;
        ModuleSpace.add(type, origins);
        try {
            var files = type.getClassLoader().getResources("META-INF/services/" + type.getName());
            while (files.hasMoreElements()) {
                var file = files.nextElement();
                try (var reader =
                        new BufferedReader(new InputStreamReader(file.openStream(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        String[] entry = line.split("#", 2)[0].split("=", 2);
                        if (entry.length == 2) {
                            for (String name : entry[0].split(",")) {
                                String key = name.trim().toLowerCase(Locale.ROOT);
                                String source = entry[1].trim() + " at " + file;
                                String previous = origins.putIfAbsent(key, source);
                                if (previous != null && !previous.equals(source)) {
                                    throw new IllegalArgumentException(
                                            "Bee collision " + key + ": " + previous + " vs " + source);
                                }
                            }
                        }
                    }
                }
            }
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot read Bee services for " + type.getName(), failure);
        }
    }

    java.util.Set<String> names() {
        return origins.keySet();
    }

    String origin(String name) {
        return origins.get(name);
    }

    T resolve(String name) {
        T selected = ModuleSpace.instance(type, name);
        if (selected != null) {
            return selected;
        }
        return origins.containsKey(name)
                ? ExtensionLoader.getExtensionLoader(type).getExtension(name)
                : null;
    }
}

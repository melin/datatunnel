package com.superior.datatunnel.common.util;

import com.superior.datatunnel.api.ConnectorProvider;
import com.superior.datatunnel.api.DataSourceType;
import com.superior.datatunnel.api.DataTunnelSink;
import com.superior.datatunnel.api.DataTunnelSource;
import com.superior.datatunnel.api.UpsertSink;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.ServiceLoader;

/** A fixed registry for one parser. No global class loader cache or hot replacement. */
public final class ConnectorRegistry {
    private final Map<String, ConnectorProvider> plugins = new HashMap<>();

    private final LegacyConnectors<DataTunnelSource> sources = new LegacyConnectors<>(DataTunnelSource.class);

    private final LegacyConnectors<DataTunnelSink> sinks = new LegacyConnectors<>(DataTunnelSink.class);

    private final Map<String, DataSourceType> legacy = new HashMap<>();

    public ConnectorRegistry(String spark, String scala) {
        this(spark, scala, ServiceLoader.load(ConnectorProvider.class));
    }

    public ConnectorRegistry(String spark, String scala, Iterable<ConnectorProvider> providers) {
        for (DataSourceType type : DataSourceType.values()) {
            legacy.put(normalize(type.name()), type);
        }
        for (ConnectorProvider plugin : providers) {
            if (plugin.apiMajor() != 5
                    || !spark.startsWith(plugin.sparkLine() + ".")
                    || !scala.startsWith(plugin.scalaBinary() + ".")
                    || !plugin.sparkLine().matches("[0-9]+[.][0-9]+")
                    || !plugin.scalaBinary().matches("[0-9]+[.][0-9]+")) {
                throw new IllegalArgumentException(
                        "Incompatible API/Spark/Scala " + origin(plugin) + " for " + spark + "/" + scala);
            }
            if (!(plugin instanceof DataTunnelSource) && !(plugin instanceof DataTunnelSink)) {
                throw new IllegalArgumentException("Missing direction " + origin(plugin));
            }
            register(plugin.identifier(), plugin);
            plugin.aliases().forEach(name -> register(name, plugin));
        }
    }

    private static String origin(ConnectorProvider plugin) {
        return plugin.getClass().getName() + " at "
                + plugin.getClass().getProtectionDomain().getCodeSource();
    }

    private static String normalize(String name) {
        if (name == null || !name.matches("[A-Za-z][A-Za-z0-9_.-]*")) {
            throw new IllegalArgumentException("Invalid connector identifier");
        }
        return name.toLowerCase(Locale.ROOT);
    }

    private void register(String name, ConnectorProvider plugin) {
        String key = normalize(name);
        String old = sources.origin(key) != null ? sources.origin(key) : sinks.origin(key);
        if (old != null) {
            throw new IllegalArgumentException("Connector collision " + key + ": " + old + " vs " + origin(plugin));
        }
        var other = plugins.putIfAbsent(key, plugin);
        if (legacy.containsKey(key) || other != null) {
            throw new IllegalArgumentException("Connector collision " + key + ": "
                    + (other == null ? "DataSourceType." + legacy.get(key) : origin(other)) + " vs " + origin(plugin));
        }
    }

    /** Installed services only. Discovery never certifies a direction or opens a connection. */
    public List<Map<String, Object>> inventory() {
        var result = new java.util.ArrayList<Map<String, Object>>();
        var names = new java.util.TreeSet<String>();
        names.addAll(sources.names());
        names.addAll(sinks.names());
        for (ConnectorProvider provider : plugins.values()) {
            names.add(normalize(provider.identifier()));
        }
        for (String name : names) {
            var plugin = plugins.get(name);
            var aliases = new java.util.TreeSet<String>();
            if (plugin != null) {
                aliases.addAll(plugin.aliases());
            }
            var directions = new java.util.TreeMap<String, String>();
            for (String direction : capabilities(name)) {
                String source = plugin != null
                        ? plugin.getClass()
                                .getProtectionDomain()
                                .getCodeSource()
                                .getLocation()
                                .toString()
                        : direction.equals("READ") ? sources.origin(name) : sinks.origin(name);
                int end = source.indexOf("!/");
                String path = end < 0 ? source : source.substring(0, end);
                directions.put(direction, path.substring(path.lastIndexOf('/') + 1));
            }
            result.add(Map.of("name", name, "aliases", aliases, "directions", directions));
        }
        return result;
    }

    public DataSourceType legacyType(String name) {
        return legacy.get(normalize(name));
    }

    public java.util.Set<String> capabilities(String name) {
        var result = new java.util.HashSet<String>();
        String key = normalize(name);
        var provider = plugins.get(key);
        if (sources.origin(key) != null || provider instanceof DataTunnelSource) {
            result.add("READ");
        }
        if (sinks.origin(key) != null || provider instanceof DataTunnelSink) {
            result.add("WRITE");
        }
        if (provider instanceof UpsertSink) {
            result.add("UPSERT");
        }
        return java.util.Set.copyOf(result);
    }

    public UpsertPlan planUpsert(String name, String table, String version, List<String> keys) throws IOException {
        var target = sink(name);
        if (!(target instanceof UpsertSink)) {
            throw new IllegalArgumentException(name + " does not support UPSERT");
        }
        return new UpsertPlan((UpsertSink) target, table, version, keys);
    }

    public DataTunnelSource source(String name) {
        var plugin = plugins.get(normalize(name));
        if (plugin instanceof DataTunnelSource) {
            return (DataTunnelSource) plugin;
        }
        return sources.resolve(normalize(name));
    }

    public DataTunnelSink sink(String name) {
        var plugin = plugins.get(normalize(name));
        if (plugin instanceof DataTunnelSink) {
            return (DataTunnelSink) plugin;
        }
        return sinks.resolve(normalize(name));
    }
}

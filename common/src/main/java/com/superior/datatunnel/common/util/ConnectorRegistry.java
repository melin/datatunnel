package com.superior.datatunnel.common.util;

import com.superior.datatunnel.api.ConnectorProvider;
import com.superior.datatunnel.api.DataSourceType;
import com.superior.datatunnel.api.DataTunnelSink;
import com.superior.datatunnel.api.DataTunnelSource;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.ServiceLoader;

/** A fixed registry for one parser. No global class loader cache or hot replacement. */
public final class ConnectorRegistry {
    private final Map<String, ConnectorProvider> plugins = new HashMap<>();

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
        var other = plugins.putIfAbsent(key, plugin);
        if (legacy.containsKey(key) || other != null) {
            throw new IllegalArgumentException("Connector collision " + key + ": "
                    + (other == null ? "DataSourceType." + legacy.get(key) : origin(other)) + " vs " + origin(plugin));
        }
    }

    public DataSourceType legacyType(String name) {
        return legacy.get(normalize(name));
    }

    public DataTunnelSource source(String name) {
        var plugin = plugins.get(normalize(name));
        var type = legacyType(name);
        if (plugin instanceof DataTunnelSource) {
            return (DataTunnelSource) plugin;
        }
        if (type != null) {
            return DatatunnelUtils.getSourceConnector(type);
        }
        return null;
    }

    public DataTunnelSink sink(String name) {
        var plugin = plugins.get(normalize(name));
        var type = legacyType(name);
        if (plugin instanceof DataTunnelSink) {
            return (DataTunnelSink) plugin;
        }
        if (type != null) {
            return DatatunnelUtils.getSinkConnector(type);
        }
        return null;
    }
}

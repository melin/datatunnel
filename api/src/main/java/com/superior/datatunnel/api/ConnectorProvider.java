package com.superior.datatunnel.api;

import java.util.Set;

/** A stateless service provider implements DataTunnelSource, DataTunnelSink or both. */
public interface ConnectorProvider {
    String identifier();

    default Set<String> aliases() {
        return Set.of();
    }

    default OptionSchema options(String direction) {
        return null;
    }

    String sparkLine();

    String scalaBinary();

    default int apiMajor() {
        return 5;
    }
}

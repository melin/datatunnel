package com.superior.datatunnel.api;

import java.util.Set;

/** A stateless service provider implements DataTunnelSource, DataTunnelSink or both. */
public interface ConnectorProvider {
    String identifier();

    default Set<String> aliases() {
        return Set.of();
    }

    String sparkLine();

    String scalaBinary();

    default int apiMajor() {
        return 5;
    }
}

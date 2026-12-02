package io.kestra.plugin.qdrant;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;
import io.swagger.v3.oas.annotations.media.Schema;

public interface QdrantConnectionInterface {
    @Schema(
        title = "The host of the Qdrant instance",
        description = "The hostname or IP address of the Qdrant gRPC endpoint."
    )
    Property<String> getHost();

    @Schema(
        title = "The port of the Qdrant instance",
        description = "The gRPC port of the Qdrant instance (default 6334)."
    )
    Property<Integer> getPort();

    @Schema(
        title = "API key",
        description = "The API key for authentication with Qdrant."
    )
    Property<String> getApiKey();

    @Schema(
        title = "Enable TLS",
        description = "Whether to use TLS/SSL for secure gRPC connection."
    )
    Property<Boolean> getTlsEnabled();

    @Schema(
        title = "Proxy configuration",
        description = """
            HTTP proxy used to reach Qdrant, for example when the workers can only get out through a proxy. \
            The gRPC traffic is tunnelled with HTTP `CONNECT`, with Basic authentication when `username` and `password` are set. \
            The proxy is used when `address` is set, and then `type: HTTP` and `port` are required \
            (`type` defaults to `DIRECT`, which means no proxy). `SOCKS` proxies and non-Basic proxy authentication (NTLM, Kerberos) are not supported. \
            Use `secret()` for the credentials."""
    )
    ProxyConfiguration getProxy();
}

package io.kestra.storage.minio.domains;

import java.net.Proxy;

import io.kestra.core.models.annotations.PluginProperty;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Builder;
import lombok.Getter;
import lombok.extern.jackson.Jacksonized;

@Getter
@Builder(toBuilder = true)
@Jacksonized
public class ProxyConfiguration {
    @Schema(
        title = "The proxy type.",
        description = """
            One of `DIRECT` (no proxy, the default), `HTTP` or `SOCKS`.
            Username and password authentication is only applied to `HTTP` proxies."""
    )
    @PluginProperty(group = "connection")
    @Builder.Default
    private Proxy.Type type = Proxy.Type.DIRECT;

    @Schema(title = "The address of the proxy server.")
    @PluginProperty(group = "connection")
    private String address;

    @Schema(title = "The port of the proxy server.")
    @PluginProperty(group = "connection")
    private Integer port;

    @Schema(
        title = "The username for proxy authentication.",
        description = """
            Basic authentication, only used with an `HTTP` proxy and when `password` is also set."""
    )
    @PluginProperty(group = "connection")
    private String username;

    @Schema(title = "The password for proxy authentication.")
    @PluginProperty(group = "connection", secret = true)
    private String password;
}

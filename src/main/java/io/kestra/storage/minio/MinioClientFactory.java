package io.kestra.storage.minio;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.SocketAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.SSLContext;
import javax.net.ssl.X509TrustManager;

import org.apache.hc.core5.ssl.SSLContexts;
import org.jetbrains.annotations.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.kestra.storage.minio.domains.ProxyConfiguration;

import io.minio.MinioClient;
import io.minio.credentials.AwsConfigProvider;
import io.minio.credentials.AwsEnvironmentProvider;
import io.minio.credentials.ChainedProvider;
import io.minio.credentials.IamAwsProvider;
import io.minio.credentials.MinioEnvironmentProvider;
import io.minio.credentials.Provider;
import io.minio.credentials.StaticProvider;
import okhttp3.Authenticator;
import okhttp3.ConnectionPool;
import okhttp3.Credentials;
import okhttp3.OkHttpClient;

public class MinioClientFactory {

    private static final Logger log = LoggerFactory.getLogger(MinioClientFactory.class);

    public static MinioClient of(final MinioConfig config) {
        try {
            MinioClient.Builder bdr;
            bdr = MinioClient.builder()
                .endpoint(config.getEndpoint(), config.getPort(), config.isSecure());

            if (config.getRegion() != null) {
                bdr.region(config.getRegion());
            }

            bdr.credentialsProvider(getCredentialProvider(config));

            bdr.httpClient(buildHttpClientWithTls(config));

            MinioClient build = bdr.build();

            if (config.isVhost()) {
                build.enableVirtualStyleEndpoint();
            }

            return build;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    static OkHttpClient createHttpClient(MinioConfig config) {
        OkHttpClient.Builder builder = new OkHttpClient.Builder();
        ProxyConfiguration proxyConf = config.getProxyConfiguration();
        if (proxyConf != null && proxyConf.getType() != Proxy.Type.DIRECT) {
            Proxy proxy = new Proxy(
                proxyConf.getType(),
                new InetSocketAddress(proxyConf.getAddress(), proxyConf.getPort())
            );
            builder.proxy(proxy);

            if (proxyConf.getType() == Proxy.Type.HTTP && hasCredentials(proxyConf)) {
                builder.proxyAuthenticator(proxyAuthenticator(proxyConf.getUsername(), proxyConf.getPassword()));
            }
        }

        if (config.getHttpConnectTimeout() != null) {
            builder.connectTimeout(config.getHttpConnectTimeout().toMillis(), TimeUnit.MILLISECONDS);
        }
        if (config.getHttpReadTimeout() != null) {
            builder.readTimeout(config.getHttpReadTimeout().toMillis(), TimeUnit.MILLISECONDS);
        }
        if (config.getHttpWriteTimeout() != null) {
            builder.writeTimeout(config.getHttpWriteTimeout().toMillis(), TimeUnit.MILLISECONDS);
        }

        // Default 30s is intentionally shorter than OkHttp's 5-min default to stay below
        // typical k8s/Istio idle-connection kill timers (~10–60s), preventing stale-connection SocketException.
        var keepAlive = config.getHttpConnectionKeepAlive();
        long keepAliveMs = keepAlive != null ? keepAlive.toMillis() : 30_000L;
        builder.connectionPool(new ConnectionPool(5, keepAliveMs, TimeUnit.MILLISECONDS));

        return builder.build();
    }

    private static boolean hasCredentials(ProxyConfiguration proxyConf) {
        return proxyConf.getUsername() != null && proxyConf.getPassword() != null;
    }

    /**
     * Returns null when the request already carried credentials so a rejected login fails at once.
     * It must not filter on the challenge scheme: OkHttp calls it preemptively for HTTPS tunnels
     * with a synthetic "OkHttp-Preemptive" 407.
     */
    static Authenticator proxyAuthenticator(String username, String password) {
        return (route, response) -> {
            if (response.request().header("Proxy-Authorization") != null) {
                return null;
            }
            return response.request().newBuilder()
                .header("Proxy-Authorization", Credentials.basic(username, password))
                .build();
        };
    }

    /**
     * Sends STS calls through the configured proxy while keeping credential endpoints direct,
     * since a corporate proxy cannot reach them and must never see their tokens.
     * See {@link #iamProxySelector(Proxy)} for the routing rule.
     */
    static OkHttpClient iamHttpClient(MinioConfig config, OkHttpClient base) {
        var proxyConf = config.getProxyConfiguration();
        var proxy = new Proxy(proxyConf.getType(), new InetSocketAddress(proxyConf.getAddress(), proxyConf.getPort()));
        return base.newBuilder()
            .proxy(null)
            .proxySelector(iamProxySelector(proxy))
            .build();
    }

    private static final Set<InetAddress> METADATA_ADDRESSES = Set.of(
        literal("169.254.169.254"),
        literal("169.254.170.2"),
        literal("169.254.170.23"),
        literal("fd00:ec2::254"),
        literal("fd00:ec2::23")
    );

    private static InetAddress literal(String address) {
        try {
            return InetAddress.getByName(address);
        } catch (UnknownHostException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Every {@code http} URI goes direct: MinIO only uses plain HTTP for IMDS and container credential
     * endpoints ({@code AWS_CONTAINER_CREDENTIALS_FULL_URI} may be a hostname such as
     * {@code localhost.localdomain} resolving to loopback), while STS is always {@code https}.
     * Link-local, loopback and metadata literals also go direct for any scheme. No DNS lookup is made.
     */
    static ProxySelector iamProxySelector(Proxy proxy) {
        return new ProxySelector() {
            @Override
            public List<Proxy> select(URI uri) {
                var direct = "http".equalsIgnoreCase(uri.getScheme()) || isDirectHost(uri.getHost());
                return List.of(direct ? Proxy.NO_PROXY : proxy);
            }

            @Override
            public void connectFailed(URI uri, SocketAddress sa, IOException ioe) {
                // nothing to do: OkHttp surfaces the failure itself
            }
        };
    }

    private static boolean isDirectHost(String host) {
        if (host == null || host.equalsIgnoreCase("localhost")) {
            return true;
        }
        var bare = host.startsWith("[") ? host.substring(1, host.length() - 1) : host;
        var isIpLiteral = bare.contains(":") || bare.chars().allMatch(c -> c == '.' || Character.isDigit(c));
        if (!isIpLiteral) {
            return false;
        }
        try {
            var address = InetAddress.getByName(bare);
            return address.isLoopbackAddress() || address.isLinkLocalAddress() || METADATA_ADDRESSES.contains(address);
        } catch (UnknownHostException e) {
            return false;
        }
    }

    /** Returns null (MinIO default client) when no proxy is configured. */
    static OkHttpClient iamClientOrNull(MinioConfig config) {
        var proxyConf = config.getProxyConfiguration();
        var useProxy = proxyConf != null && proxyConf.getType() != Proxy.Type.DIRECT;
        return useProxy ? iamHttpClient(config, createHttpClient(config)) : null;
    }

    @NotNull
    public static Provider getCredentialProvider(final MinioConfig config) {
        Provider provider;
        if (config.getAccessKey() != null && config.getSecretKey() != null) {
            provider = new StaticProvider(config.getAccessKey(), config.getSecretKey(), null);
        } else {
            // Otherwise, by default configure the credential chains.
            provider = new ChainedProvider(
                new AwsEnvironmentProvider(),
                new MinioEnvironmentProvider(),
                new AwsConfigProvider(null, null),
                new IamAwsProvider(null, iamClientOrNull(config))
            );
        }
        return provider;
    }

    private static OkHttpClient buildHttpClientWithTls(MinioConfig config) throws Exception {
        OkHttpClient.Builder builder = createHttpClient(config).newBuilder();

        if (config.getSslOptions() != null && config.getSslOptions().getInsecureTrustAllCertificates().equals(Boolean.TRUE)) {
            log.warn(
                "SECURITY WARNING: insecureTrustAllCertificates is enabled. " +
                "All TLS certificate and hostname verification is DISABLED for MinIO connections. " +
                "This setting must NEVER be used in production environments as it exposes all " +
                "credentials and data in transit to man-in-the-middle attacks. " +
                "Use a properly configured CA trust store instead."
            );
            SSLContext sslContext = SSLContexts.custom()
                .loadTrustMaterial(null, (chain, authType) -> true)
                .build();

            builder.sslSocketFactory(sslContext.getSocketFactory(), CustomTrustManager.INSTANCE);
            builder.hostnameVerifier((h, s) -> true);

        } else if (config.getClientPem() != null || config.getCaPem() != null) {
            OkHttpClient tlsClient = MinioHttpClientUtils.withPemCertificate(
                config.getClientPem() != null
                    ? new ByteArrayInputStream(config.getClientPem().getBytes(StandardCharsets.UTF_8))
                    : null,
                config.getCaPem() != null
                    ? new ByteArrayInputStream(config.getCaPem().getBytes(StandardCharsets.UTF_8))
                    : null
            );

            builder.sslSocketFactory(tlsClient.sslSocketFactory(), CustomTrustManager.INSTANCE);
        }

        return builder.build();
    }

    private static class CustomTrustManager implements X509TrustManager {
        static final CustomTrustManager INSTANCE = new CustomTrustManager();

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType) {
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType) {
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return new X509Certificate[0];
        }
    }
}

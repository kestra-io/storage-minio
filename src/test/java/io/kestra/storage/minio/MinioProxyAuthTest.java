package io.kestra.storage.minio;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.URI;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpServer;

import io.kestra.storage.minio.domains.ProxyConfiguration;

import io.minio.BucketExistsArgs;
import okhttp3.Authenticator;
import okhttp3.Credentials;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.Response;
import okhttp3.ResponseBody;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MinioProxyAuthTest {
    private static final String USER = "proxy-user";
    private static final String PASSWORD = "proxy-pass";
    private static final String EXPECTED = Credentials.basic(USER, PASSWORD);

    private HttpServer proxy;
    private final List<String> seenAuthorizations = new CopyOnWriteArrayList<>();

    @BeforeEach
    void startProxy() throws IOException {
        proxy = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        proxy.createContext("/", exchange -> {
            var auth = exchange.getRequestHeaders().getFirst("Proxy-Authorization");
            seenAuthorizations.add(auth == null ? "<none>" : auth);
            if (EXPECTED.equals(auth)) {
                exchange.sendResponseHeaders(200, -1);
            } else {
                exchange.getResponseHeaders().add("Proxy-Authenticate", "Basic realm=\"test\"");
                exchange.sendResponseHeaders(407, -1);
            }
            exchange.close();
        });
        proxy.start();
    }

    @AfterEach
    void stopProxy() {
        proxy.stop(0);
    }

    private MinioStorage storage(String username, String password) {
        return storage(ProxyConfiguration.builder()
            .type(Proxy.Type.HTTP)
            .address("127.0.0.1")
            .port(proxy.getAddress().getPort())
            .username(username)
            .password(password)
            .build());
    }

    private static MinioStorage storage(ProxyConfiguration proxyConfiguration) {
        return MinioStorage.builder()
            .endpoint("s3.example.test")
            .port(9000)
            .secure(false)
            .region("us-east-1")
            .accessKey("ak")
            .secretKey("sk")
            .bucket("unittest")
            .proxyConfiguration(proxyConfiguration)
            .build();
    }

    @Test
    void shouldAuthenticateAgainstProxy() throws Exception {
        var client = MinioClientFactory.of(storage(USER, PASSWORD));

        assertThat(client.bucketExists(BucketExistsArgs.builder().bucket("unittest").build()), is(true));
        assertThat(seenAuthorizations, contains("<none>", EXPECTED));
    }

    @Test
    void shouldFailAfterSingleRetryOnWrongCredentials() {
        var client = MinioClientFactory.of(storage(USER, "wrong"));

        assertThrows(Exception.class, () -> client.bucketExists(BucketExistsArgs.builder().bucket("unittest").build()));
        assertThat(seenAuthorizations, contains("<none>", Credentials.basic(USER, "wrong")));
    }

    @Test
    void shouldNotSendAuthorizationWithoutCredentials() {
        var client = MinioClientFactory.of(storage(null, null));

        assertThrows(Exception.class, () -> client.bucketExists(BucketExistsArgs.builder().bucket("unittest").build()));
        assertThat(seenAuthorizations, contains("<none>"));
    }

    @Test
    void authenticatorShouldAnswerPreemptiveAndRealChallenges() throws IOException {
        var authenticator = MinioClientFactory.proxyAuthenticator(USER, PASSWORD);
        var request = new Request.Builder().url("https://s3.example.test/").build();

        for (var challenge : List.of("OkHttp-Preemptive", "Basic realm=\"test\"")) {
            var retried = authenticator.authenticate(null, response(request, challenge));
            assertThat(retried, is(notNullValue()));
            assertThat(retried.header("Proxy-Authorization"), is(EXPECTED));
        }
    }

    @Test
    void authenticatorShouldGiveUpWhenCredentialsWereAlreadySent() throws IOException {
        var authenticator = MinioClientFactory.proxyAuthenticator(USER, PASSWORD);
        var request = new Request.Builder().url("https://s3.example.test/")
            .header("Proxy-Authorization", EXPECTED)
            .build();

        assertThat(authenticator.authenticate(null, response(request, "Basic realm=\"test\"")), is(nullValue()));
    }

    @Test
    void iamSelectorShouldKeepMetadataEndpointsDirect() {
        var configured = new Proxy(Proxy.Type.HTTP, new InetSocketAddress("127.0.0.1", 3128));
        var selector = MinioClientFactory.iamProxySelector(configured);

        for (var url : List.of(
            "http://169.254.169.254/latest/meta-data",
            "http://169.254.170.2/v2/credentials",
            "http://[fd00:ec2::254]/latest/meta-data",
            "http://localhost:8080/",
            "http://localhost.localdomain:51679/creds",
            "http://ip6-localhost:51679/creds")) {
            assertThat(url, selector.select(URI.create(url)), contains(Proxy.NO_PROXY));
        }
        assertThat(selector.select(URI.create("https://sts.amazonaws.com/")), contains(configured));
    }

    @Test
    void iamClientShouldUseSelectorAndInheritAuthenticator() {
        var config = storage(USER, PASSWORD);
        var base = MinioClientFactory.createHttpClient(config);
        var iam = MinioClientFactory.iamHttpClient(config, base);

        assertThat(iam.proxy(), is(nullValue()));
        assertThat(iam.proxyAuthenticator(), is(not(Authenticator.NONE)));
        assertThat(iam.proxyAuthenticator(), is(sameInstance(base.proxyAuthenticator())));

        var selected = iam.proxySelector().select(URI.create("https://sts.amazonaws.com/"));
        assertThat(selected, hasSize(1));
        assertThat(selected.get(0).type(), is(Proxy.Type.HTTP));
        assertThat(selected.get(0).address(), is(new InetSocketAddress("127.0.0.1", proxy.getAddress().getPort())));
        assertThat(iam.proxySelector().select(URI.create("http://169.254.169.254/")), contains(Proxy.NO_PROXY));
        assertThat(iam.proxySelector().select(URI.create("http://localhost.localdomain:51679/creds")), contains(Proxy.NO_PROXY));
    }

    @Test
    void iamClientShouldBeBuiltOnlyWhenProxyConfigured() {
        assertThat(MinioClientFactory.iamClientOrNull(storage(USER, PASSWORD)), is(notNullValue()));

        var direct = storage(ProxyConfiguration.builder().type(Proxy.Type.DIRECT).build());
        assertThat(MinioClientFactory.iamClientOrNull(direct), is(nullValue()));
        assertThat(MinioClientFactory.iamClientOrNull(storage((ProxyConfiguration) null)), is(nullValue()));
    }

    private static Response response(Request request, String challenge) {
        return new Response.Builder()
            .request(request)
            .protocol(Protocol.HTTP_1_1)
            .code(407)
            .message("Proxy Authentication Required")
            .header("Proxy-Authenticate", challenge)
            .body(ResponseBody.create(new byte[0], null))
            .build();
    }
}

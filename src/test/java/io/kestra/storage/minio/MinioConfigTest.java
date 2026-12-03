package io.kestra.storage.minio;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.kestra.core.serializers.JacksonMapper;
import io.kestra.storage.minio.internal.BytesSize;

class MinioConfigTest {

    private static final Map<String, Object> DEFAULT_CONFIG = Map.of(
        "accessKey", "test-access-key",
        "secretKey", "test-secret-key",
        "endpoint", "localhost",
        "bucket", "unittest",
        "port", 9000
    );

    @Test
    void shouldDeserializeGivenByteSizeInLong() {
        HashMap<String, Object> config = new HashMap<>(DEFAULT_CONFIG);
        config.put("partSize", 1024);
        MinioStorage storage = JacksonMapper.toMap(config, MinioStorage.class);
        Assertions.assertEquals(new BytesSize(1024), storage.getPartSize());
    }

    @Test
    void shouldDeserializeGivenByteSizeInString() {
        HashMap<String, Object> config = new HashMap<>(DEFAULT_CONFIG);
        config.put("partSize", "50MB");
        MinioStorage storage = JacksonMapper.toMap(config, MinioStorage.class);
        Assertions.assertEquals(new BytesSize("50MB"), storage.getPartSize());
        Assertions.assertEquals(new BytesSize(1024 * 1024 * 50), storage.getPartSize());
    }

    @Test
    void shouldThrowWhenDeserializingGivenInvalidByteSize() {
        HashMap<String, Object> config = new HashMap<>(DEFAULT_CONFIG);
        config.put("partSize", "50TB"); // not supported
        Assertions.assertThrows(IllegalArgumentException.class, () -> JacksonMapper.toMap(config, MinioStorage.class));
    }

    @Test
    void shouldAcceptUnknownProperty() {
        HashMap<String, Object> config = new HashMap<>(DEFAULT_CONFIG);
        config.put("foo", "bar"); // unknown
        Assertions.assertDoesNotThrow(() -> JacksonMapper.toMap(config, MinioStorage.class));
    }

    @Test
    void shouldDeserializeProxyConfiguration() {
        HashMap<String, Object> config = new HashMap<>(DEFAULT_CONFIG);
        config.put("proxyConfiguration", Map.of(
            "type", "HTTP",
            "address", "proxy.example.com",
            "port", 3128,
            "username", "user",
            "password", "pass"
        ));
        MinioStorage storage = JacksonMapper.toMap(config, MinioStorage.class);
        var proxy = storage.getProxyConfiguration();
        Assertions.assertEquals(java.net.Proxy.Type.HTTP, proxy.getType());
        Assertions.assertEquals("proxy.example.com", proxy.getAddress());
        Assertions.assertEquals(3128, proxy.getPort());
        Assertions.assertEquals("user", proxy.getUsername());
        Assertions.assertEquals("pass", proxy.getPassword());
    }
}

package com.example.embed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Runs {@link HttpEmbedder} against a local stand-in for an OpenAI-compatible endpoint. */
class HttpEmbedderTest {

    private HttpServer server;
    private final AtomicReference<String> requestBody = new AtomicReference<>();
    private final AtomicReference<String> authorization = new AtomicReference<>();
    private volatile int status = 200;
    private volatile String responseBody;

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/v1/embeddings",
                exchange -> {
                    requestBody.set(
                            new String(
                                    exchange.getRequestBody().readAllBytes(),
                                    StandardCharsets.UTF_8));
                    authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
                    byte[] bytes = responseBody.getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(status, bytes.length);
                    exchange.getResponseBody().write(bytes);
                    exchange.close();
                });
        server.start();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    private String url() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/v1/embeddings";
    }

    @Test
    void sendsOneRequestAndReturnsVectorsInInputOrder() throws Exception {
        // Out of order on purpose: the index field decides the position.
        responseBody =
                """
                {"data": [
                  {"index": 1, "embedding": [0.3, 0.4]},
                  {"index": 0, "embedding": [0.1, 0.2]}
                ]}
                """;

        List<float[]> vectors =
                new HttpEmbedder(url(), "test-model", "secret").embed(List.of("first", "second"));

        assertThat(vectors).hasSize(2);
        assertThat(vectors.get(0)).containsExactly(0.1f, 0.2f);
        assertThat(vectors.get(1)).containsExactly(0.3f, 0.4f);
        assertThat(requestBody.get())
                .isEqualTo("{\"model\":\"test-model\",\"input\":[\"first\",\"second\"]}");
        assertThat(authorization.get()).isEqualTo("Bearer secret");
    }

    @Test
    void failsOnMissingEmbeddings() {
        responseBody = """
                {"data": [{"index": 0, "embedding": [0.1]}]}
                """;

        assertThatThrownBy(() -> new HttpEmbedder(url(), "m", null).embed(List.of("a", "b")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Expected 2 embeddings");
        assertThat(authorization.get()).isNull();
    }

    @Test
    void failsOnHttpError() {
        status = 429;
        responseBody = "{\"error\": \"rate limited\"}";

        assertThatThrownBy(() -> new HttpEmbedder(url(), "m", null).embed(List.of("a")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("HTTP 429");
    }
}

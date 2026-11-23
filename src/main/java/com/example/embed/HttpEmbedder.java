package com.example.embed;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Calls an OpenAI-compatible {@code POST /v1/embeddings} endpoint: OpenAI itself, or a local
 * server such as Ollama ({@code http://localhost:11434/v1/embeddings}).
 */
public class HttpEmbedder implements Embedder {

    private static final Logger LOG = LoggerFactory.getLogger(HttpEmbedder.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    private final URI url;
    private final String model;
    private final String apiKey;
    private final HttpClient client;

    public HttpEmbedder(String url, String model, String apiKey) {
        this.url = URI.create(url);
        this.model = model;
        this.apiKey = apiKey;
        this.client = HttpClient.newBuilder().connectTimeout(TIMEOUT).build();
        LOG.info("Embedding with model {} at {}", model, url);
    }

    @Override
    public List<float[]> embed(List<String> texts) throws Exception {
        ObjectNode body = JSON.createObjectNode().put("model", model);
        texts.forEach(body.putArray("input")::add);

        HttpRequest.Builder request =
                HttpRequest.newBuilder(url)
                        .timeout(TIMEOUT)
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)));
        if (apiKey != null && !apiKey.isBlank()) {
            request.header("Authorization", "Bearer " + apiKey);
        }
        HttpResponse<String> response =
                client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IOException(
                    "Embedding request failed with HTTP " + response.statusCode() + ": "
                            + response.body());
        }
        LOG.info("Embedding request with {} texts", texts.size());
        return parse(JSON.readTree(response.body()), texts.size());
    }

    /** Reads {@code data[*].embedding}, placing each vector by its {@code index}. */
    static List<float[]> parse(JsonNode response, int expected) throws IOException {
        float[][] vectors = new float[expected][];
        for (JsonNode item : response.path("data")) {
            int index = item.path("index").asInt(-1);
            if (index < 0 || index >= expected) {
                throw new IOException("Unexpected embedding index " + index + " in: " + response);
            }
            JsonNode embedding = item.path("embedding");
            float[] vector = new float[embedding.size()];
            for (int i = 0; i < vector.length; i++) {
                vector[i] = (float) embedding.get(i).asDouble();
            }
            vectors[index] = vector;
        }
        if (Arrays.stream(vectors).anyMatch(v -> v == null)) {
            throw new IOException("Expected " + expected + " embeddings, got: " + response);
        }
        return new ArrayList<>(Arrays.asList(vectors));
    }
}

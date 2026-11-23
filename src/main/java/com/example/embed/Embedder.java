package com.example.embed;

import java.util.List;
import java.util.Map;
import org.apache.flink.table.functions.FunctionContext;

/**
 * An embedding provider's client. Takes a list of strings and returns one vector per string, in
 * order.
 */
public interface Embedder {

    /** Job parameter (or env var {@code EMBEDDER_URL}) for an OpenAI-compatible endpoint. */
    String URL = "embedder.url";

    /** Job parameter (or env var {@code EMBEDDER_MODEL}) naming the model to ask for. */
    String MODEL = "embedder.model";

    /** Ollama's small embedding model; any model your endpoint serves will do. */
    String DEFAULT_MODEL = "nomic-embed-text";

    /** Env var holding the API key, if the endpoint needs one. Never a job parameter. */
    String API_KEY_ENV = "EMBEDDER_API_KEY";

    List<float[]> embed(List<String> texts) throws Exception;

    /**
     * Picks the embedder from the job parameters, falling back to environment variables. With no
     * URL configured, returns a {@link FakeEmbedder}, so the example runs without an API key.
     */
    static Embedder connect(FunctionContext context) {
        Map<String, String> env = System.getenv();
        String url = setting(context, URL, env.get("EMBEDDER_URL"));
        if (url == null || url.isBlank()) {
            return new FakeEmbedder();
        }
        String model = setting(context, MODEL, env.get("EMBEDDER_MODEL"));
        if (model == null || model.isBlank()) {
            model = DEFAULT_MODEL;
        }
        return new HttpEmbedder(url, model, env.get(API_KEY_ENV));
    }

    private static String setting(FunctionContext context, String key, String fallback) {
        try {
            return context.getJobParameter(key, fallback);
        } catch (RuntimeException e) {
            return fallback; // job parameters aren't available everywhere, e.g. during planning
        }
    }
}

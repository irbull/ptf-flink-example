package com.example.embed;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A deterministic stand-in for an embedding API: no network, no key. Each text gets a unit vector
 * derived from its SHA-256 hash, so the same text always gets the same vector.
 *
 * <p>Every request is logged and its size recorded in {@link #REQUESTS}, which the tests (running
 * in one JVM with a MiniCluster) use to count requests.
 */
public class FakeEmbedder implements Embedder {

    private static final Logger LOG = LoggerFactory.getLogger(FakeEmbedder.class);

    static final int DIMENSIONS = 8;

    /** The size of each request made in this JVM, in order. */
    public static final List<Integer> REQUESTS = new CopyOnWriteArrayList<>();

    @Override
    public List<float[]> embed(List<String> texts) throws Exception {
        REQUESTS.add(texts.size());
        LOG.info("Embedding request with {} texts", texts.size());
        List<float[]> vectors = new ArrayList<>(texts.size());
        for (String text : texts) {
            vectors.add(vectorFor(text));
        }
        return vectors;
    }

    /** The vector this embedder returns for {@code text}. */
    public static float[] vectorFor(String text) throws Exception {
        byte[] hash =
                MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
        float[] vector = new float[DIMENSIONS];
        double norm = 0;
        for (int i = 0; i < DIMENSIONS; i++) {
            // Two hash bytes per dimension, mapped to [-1, 1).
            int bits = ((hash[2 * i] & 0xff) << 8) | (hash[2 * i + 1] & 0xff);
            vector[i] = bits / 32768f - 1f;
            norm += vector[i] * vector[i];
        }
        float scale = (float) (1 / Math.sqrt(norm));
        for (int i = 0; i < DIMENSIONS; i++) {
            vector[i] = Math.round(vector[i] * scale * 1000) / 1000f;
        }
        return vector;
    }
}

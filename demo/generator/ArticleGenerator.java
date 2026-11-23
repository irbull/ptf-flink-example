import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Produces help-centre article edits to Kafka as JSON, keyed by tenant.
 *
 * <ul>
 *   <li>acme is busy, globex is steady, initech edits about once a minute.
 *   <li>Doc ids come from a small range, so the same article is edited again and again.
 *   <li>Timestamps are up to {@code JITTER_MS} in the past, so edits arrive out of order (but
 *       inside the 5-second watermark delay).
 *   <li>About one edit in {@code LATE_ONE_IN} is a stale copy from 20-60 seconds ago. It arrives
 *       behind the watermark, so the function drops it and counts it.
 * </ul>
 *
 * <p>Needs only the Kafka client jars; see the Dockerfile next to it.
 */
public class ArticleGenerator {

    private static final String[] TITLES = {
        "Resetting a password", "Exporting invoices", "Inviting your team", "Setting up SSO",
        "Changing your plan", "Deleting an account", "Connecting Slack", "Using the API",
    };
    private static final DateTimeFormatter SQL_TIMESTAMP =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    private static final long JITTER_MS = 3_000;
    private static final int LATE_ONE_IN = 50;

    public static void main(String[] args) throws Exception {
        String bootstrap = env("BOOTSTRAP_SERVERS", "kafka:9092");
        String topic = env("TOPIC", "articles");
        int perSecond = Integer.parseInt(env("EDITS_PER_SECOND", "20"));
        Random random = new Random();

        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("linger.ms", "20");

        createTopic(props, topic);
        // Tells the compose healthcheck the topic exists, so the Flink job can start.
        java.nio.file.Files.writeString(java.nio.file.Path.of("/tmp/ready"), "ok");
        System.out.printf("Producing %d edits/s to %s at %s%n", perSecond, topic, bootstrap);

        long sent = 0;
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            while (true) {
                long now = System.currentTimeMillis();
                String tenant = pickTenant(random);
                int docs = tenant.equals("acme") ? 200 : 30;
                String docId = String.valueOf(1 + random.nextInt(docs));
                boolean late = random.nextInt(LATE_ONE_IN) == 0;
                long at = late
                        ? now - 20_000 - random.nextInt(40_000)
                        : now - (long) (random.nextDouble() * JITTER_MS);
                String title = TITLES[Integer.parseInt(docId) % TITLES.length];
                String json = String.format(
                        "{\"tenant_id\":\"%s\",\"doc_id\":\"%s\",\"title\":\"%s\","
                                + "\"body\":\"Revision %d of article %s.\",\"updated_at\":\"%s\"}",
                        tenant, docId, title, sent, docId, format(at));
                producer.send(new ProducerRecord<>(topic, tenant, json));
                if (late || sent % 200 == 0) {
                    System.out.println((late ? "late  " : "edit  ") + json);
                }
                sent++;
                Thread.sleep(1000 / perSecond);
            }
        }
    }

    private static long lastInitech;

    /** initech once a minute; otherwise acme ~70%, globex ~30%. */
    private static String pickTenant(Random random) {
        long now = System.currentTimeMillis();
        if (now - lastInitech >= 60_000) {
            lastInitech = now;
            return "initech";
        }
        return random.nextInt(10) < 7 ? "acme" : "globex";
    }

    private static String format(long epochMillis) {
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneOffset.UTC)
                .format(SQL_TIMESTAMP);
    }

    private static void createTopic(Properties props, String topic) throws Exception {
        try (Admin admin = Admin.create(props)) {
            admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1))).all().get();
            System.out.println("Created topic " + topic + " with 3 partitions");
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) {
                throw e;
            }
        }
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}

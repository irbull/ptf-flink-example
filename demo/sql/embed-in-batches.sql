-- Article edits from Kafka. The watermark trails the latest edit by five seconds.
CREATE TABLE articles (
  tenant_id  STRING,
  doc_id     STRING,
  title      STRING,
  body       STRING,
  updated_at TIMESTAMP(3),
  WATERMARK FOR updated_at AS updated_at - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'articles',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'embed-in-batches',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  -- A partition with no edits holds the watermark back. Stop waiting for it after 5 seconds.
  'scan.watermark.idle-timeout' = '5 s'
);

-- The function's class comes from the jar; USING JAR ships it with the job.
CREATE FUNCTION EMBED_IN_BATCHES
  AS 'com.example.embed.EmbedInBatches'
  USING JAR '/opt/ptf/flink-ptf-embed-example.jar';

-- Prints each row to the TaskManager's stdout: docker compose logs -f taskmanager
CREATE TABLE article_embeddings (
  tenant_id  STRING,
  doc_id     STRING,
  updated_at TIMESTAMP(3),
  title      STRING,
  embedding  ARRAY<FLOAT NOT NULL>,
  rowtime    TIMESTAMP(3)
) WITH (
  'connector' = 'print'
);

INSERT INTO article_embeddings
SELECT *
FROM EMBED_IN_BATCHES(
  input   => TABLE articles PARTITION BY tenant_id,
  on_time => DESCRIPTOR(updated_at)
);

# EmbedInBatches: a Flink Process Table Function

A runnable Apache Flink 2.3 example of a Process Table Function (PTF) that buffers article edits per tenant and sends them to an embedding API fifty at a time. It is the companion project to the post "Building a Flink PTF with Open-Source Flink".

What it does, in one paragraph: article edits arrive from Kafka. For each tenant, the function keeps the newest edit of each article in Flink state and sets one event-time timer. When fifty edits are ready, or the oldest has waited thirty seconds of event time, it sends them to the embedder in one request and emits one row per article. Edits that arrive behind the watermark are dropped and counted, and the function keeps its own copy of the watermark in state so this still works after a restart.

It runs with no API key: the default embedder is a deterministic fake that hashes the text into a small vector. You can point it at a real OpenAI-compatible endpoint (OpenAI, or a local Ollama) with one environment variable.

## Prerequisites

- Docker with Compose v2. That's all you need for the demo and for the tests.
- Optional, to build and test without Docker: Java 17 or 21 and Maven 3.9.

Flink 2.3 or later is required. In Flink 2.1 and 2.2, the runtime drops late rows before `eval` sees them and ignores timers registered at or before the watermark, so the late-edit counting here would never fire.

## Quickstart

```bash
docker compose up --build -d
docker compose logs -f taskmanager | grep '+I\['
```

This starts:

| Service | What it is |
| --- | --- |
| `kafka` | A single-node Kafka 4.2 broker in KRaft mode (no ZooKeeper). |
| `generator` | Produces about 20 article edits a second to the `articles` topic (3 partitions): a busy tenant (`acme`), a steady one (`globex`) and a quiet one (`initech`, once a minute). Doc ids repeat, timestamps jitter up to 3 seconds out of order, and about one edit in fifty is a stale copy from 20-60 seconds ago. |
| `jobmanager`, `taskmanager` | A Flink 2.3 session cluster with the Kafka SQL connector. Web UI: http://localhost:8081 |
| `sql-client` | Runs [`demo/sql/embed-in-batches.sql`](demo/sql/embed-in-batches.sql) once: `CREATE TABLE articles` (Kafka, with a watermark), `CREATE FUNCTION ... USING JAR`, and an `INSERT` into a `print` table. Then it exits; the job keeps running. |

After about ten seconds you should see rows like these (the embedding is the fake one, eight dimensions):

```
+I[acme, 189, 2026-11-23T05:07:04.825, Deleting an account, [0.282, -0.58, 0.018, 0.422, -0.541, 0.219, 0.158, -0.201], 2026-11-23T05:07:04.825]
+I[globex, 17, 2026-11-23T04:48:25.841, Exporting invoices, [-0.318, 0.146, 0.522, 0.163, 0.374, 0.346, -0.246, -0.508], 2026-11-23T04:48:43.895]
+I[initech, 30, 2026-11-23T04:48:12.847, Connecting Slack, [-0.43, -0.466, 0.006, 0.311, 0.415, 0.189, -0.308, -0.446], 2026-11-23T04:48:42.847]
```

The columns are `tenant_id, doc_id, updated_at, title, embedding, rowtime`. Flink adds `tenant_id` (the `PARTITION BY` column) in front and `rowtime` (the timer that sent the batch) at the end. Rows from the same batch share a `rowtime`. It can be earlier than `updated_at`: a batch includes every edit the watermark has passed by the time the timer fires. `initech` edits once a minute, so its rows go alone, thirty seconds after the edit.

To see the batching, look at the request sizes:

```bash
docker compose logs taskmanager | grep 'Embedding request'
```

To see the late-edit counter, open the job in the web UI, pick the `ProcessTableFunction` vertex, and add the `lateEdits` metric under **Metrics**. Or from the REST API:

```bash
JOB=$(curl -s localhost:8081/jobs | python3 -c 'import json,sys; print(json.load(sys.stdin)["jobs"][0]["id"])')
VERTEX=$(curl -s localhost:8081/jobs/$JOB | python3 -c 'import json,sys; print([v["id"] for v in json.load(sys.stdin)["vertices"] if "ProcessTable" in v["name"]][0])')
curl -s -g "localhost:8081/jobs/$JOB/vertices/$VERTEX/metrics?get=0.ProcessTableFunction[3].lateEdits"
```

In a 20-minute run it counted 45 of the generator's 47 stale edits; the other two arrived before the first watermark, when nothing can be late yet.

Stop everything with:

```bash
docker compose down
```

## Running the tests

```bash
mvn verify
```

or, without a local JDK:

```bash
docker run --rm -v "$PWD":/src -w /src maven:3.9-eclipse-temurin-21 mvn -B verify
```

`EmbedInBatchesITCase` runs the function from SQL on a Flink MiniCluster. A scripted source emits edits and watermarks in an exact order, so each test knows where the watermark is. The tests cover:

- Fifty ready articles make one request and fifty rows, sent when the batch is full rather than at the deadline.
- An article edited twice is embedded once, for the newer version, even when the edits arrive out of order.
- A quiet tenant's buffer is flushed at its deadline once another tenant moves the watermark past it.
- Articles that keep being edited still go at their deadline. Thirty seconds count from an article's first waiting edit, not its latest; otherwise a tenant with a few busy articles is never sent.
- A late edit is dropped and counted (`lateEdits` metric).
- After a savepoint and restore, a stale edit is dropped thanks to the watermark kept in state, and an edit that was waiting at the savepoint is still sent. If you make `advanceWatermark` return only the runtime watermark, this test fails: right after the restore the runtime watermark is null and the stale edit goes through.

`HttpEmbedderTest` checks the HTTP client against a local stand-in server.

## Using a real embedder

The function picks its embedder in `Embedder.connect`. With no URL set, it uses `FakeEmbedder`. With a URL, it uses `HttpEmbedder`, which calls an OpenAI-compatible `POST /v1/embeddings` endpoint.

Settings are read from Flink job parameters first, then environment variables on the TaskManager:

| Job parameter | Environment variable | Default |
| --- | --- | --- |
| `embedder.url` | `EMBEDDER_URL` | none (fake embedder) |
| `embedder.model` | `EMBEDDER_MODEL` | `nomic-embed-text` |
| | `EMBEDDER_API_KEY` | none (sent as `Authorization: Bearer ...` when set) |

Local Ollama:

```bash
ollama pull nomic-embed-text
EMBEDDER_URL=http://host.docker.internal:11434/v1/embeddings docker compose up --build -d
```

OpenAI:

```bash
EMBEDDER_URL=https://api.openai.com/v1/embeddings \
EMBEDDER_MODEL=text-embedding-3-small \
EMBEDDER_API_KEY=sk-... \
docker compose up --build -d
```

The output column is `ARRAY<FLOAT NOT NULL>`, so any vector size works.

To set it per job instead, add this to the SQL before the `INSERT`:

```sql
SET 'pipeline.global-job-parameters' = 'embedder.url:http://host.docker.internal:11434/v1/embeddings,embedder.model:nomic-embed-text';
```

## Project layout

```
src/main/java/com/example/embed/
  EmbedInBatches.java     the PTF
  Embedder.java           the embedder interface and how one is chosen
  FakeEmbedder.java       deterministic, no network
  HttpEmbedder.java       OpenAI-compatible /v1/embeddings client
src/test/java/com/example/embed/
  EmbedInBatchesITCase.java   SQL on a MiniCluster with scripted watermarks
  ScriptedPipeline.java       the scripted source and collecting sink
  HttpEmbedderTest.java
demo/
  Dockerfile              builds the function jar and a Flink 2.3 image with the Kafka connector
  sql/embed-in-batches.sql
  generator/              the Kafka article generator
docker-compose.yml
```

The function jar is built with `mvn package` (`target/flink-ptf-embed-example-1.0-SNAPSHOT.jar`). Jackson, used only by `HttpEmbedder`, is shaded into it.

## Troubleshooting

**No output at all.** Check the job is running at http://localhost:8081 and that the generator is producing (`docker compose logs generator`). If `sql-client` failed, `docker compose logs sql-client` shows why. Rerun it with `docker compose up sql-client`.

**The watermark doesn't advance, so nothing is ever sent.** Timers here are event-time timers: they fire when the watermark passes them, not when wall-clock time passes. The watermark only moves when new edits arrive. If the whole stream goes quiet, buffered edits wait until edits start again. That's expected. If edits *are* arriving and nothing comes out, see the next point.

**Idle partitions.** The source's watermark is the minimum across the Kafka partitions it reads. A partition that never gets data holds it back forever. The generator keys by tenant, and with three tenants and three partitions at least one partition can easily be empty. The `articles` table sets `'scan.watermark.idle-timeout' = '5 s'`, so a partition with no data for five seconds stops counting. If you change the table or use your own topic, keep that option (or set `table.exec.source.idle-timeout`).

**Lots of late edits.** The `lateEdits` counter climbs when edits arrive more than five seconds behind the newest one, which is the watermark delay in `CREATE TABLE`. The generator sends about one stale edit in fifty on purpose. With real data, a counter that climbs steadily means the watermark delay is too tight.

**A tenant's rows arrive in small batches.** Batches are per tenant. A tenant that edits rarely never fills fifty, so its buffer goes at its thirty-second deadline. That's the trade-off the `PARTITION BY` key decides.

**`Cannot find function` / `ClassNotFoundException: com.example.embed.EmbedInBatches`.** The jar path in `CREATE FUNCTION ... USING JAR` must exist where the SQL client runs. In the demo it is `/opt/ptf/flink-ptf-embed-example.jar`, baked into the image.

**Rebuilding after a code change.** `docker compose up --build -d` rebuilds the image. The running job keeps the old code. Cancel it in the web UI (or `docker compose down`), then start again.

## Versions

- Flink 2.3.0 (`flink:2.3.0-java21` image; the code compiles for Java 17).
- Kafka SQL connector `flink-sql-connector-kafka` 5.0.0-2.2. There is no release built against 2.3 yet; the 2.2 build runs on 2.3 in this demo.
- Kafka 4.2.2 (KRaft).

## Differences from the originally published code

The code in the post "What We Learned Building Our First Flink PTF" was never compiled. Getting it to run needed these changes:

1. **`boxed(...)` around the vector in `embedAndEmit`.** Inside a `ROW`, Flink converts `ARRAY<FLOAT NOT NULL>` from `Float[]`. Emitting the `float[]` the embedder returns fails at runtime with `ClassCastException: [F cannot be cast to [Ljava.lang.Object;`.
2. **`waiting_since` in the pending map, and `Waiting.due()` / `earliestDue()` in `onTimer`.** The original measured `MAX_WAIT` from an article's newest edit. An article edited more often than every 30 seconds never became overdue, so a tenant with fewer than fifty busy articles was never sent (the demo's `globex` tenant produced no output at all). The wait now counts from the article's first waiting edit, and the next timer is never before the watermark.
3. **`earliest(...)` and `latest(...)` are written out.** The post only described `earliest` in a comment.
4. Imports, a package (`com.example.embed`), and `Embedder.connect(FunctionContext)`, which the post left to the reader.

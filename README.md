# flink-deadletter

A small Flink streaming job that validates events from Kafka and routes malformed
records to a dead-letter side output instead of failing the pipeline.

## Why

One bad record should never stop a stream. This job keeps the happy path clean
(validated events go to `events.valid`) and captures rejected records with the
reason for rejection on `events.deadletter`, so they can be inspected and
replayed without re-reading the whole topic.

## Delivery guarantees

- Checkpointing is enabled with `EXACTLY_ONCE` mode and a 30 second interval.
- Kafka sinks use transactional delivery with two-phase commit on checkpoints.
- Side-output records are checkpointed together with the main output; a
  dead-letter record is never emitted twice for the same checked-offset input
  unless the job is restored from an earlier checkpoint.
- Event parsing is deterministic, so replaying a record produces the same
  result.

## Replay procedure

1. Inspect the dead-letter topic:

   ```sh
   kafka-console-consumer.sh --bootstrap-server localhost:9092 \
     --topic events.deadletter --from-beginning
   ```

2. Fix the producer or the schema of the offending records.
3. Copy the affected records from `events.deadletter` into `events.raw`
   (preserving keys and headers), or produce a corrected payload with the same
   key.
4. The job consumes them normally. Do not reset consumer offsets unless you
   intend to reprocess the whole partition; if you do, take a savepoint first:

   ```sh
   flink stop --savepointPath s3://checkpoints/flink-deadletter <job-id>
   flink run -s s3://checkpoints/flink-deadletter/savepoint-<id> target/flink-deadletter.jar
   ```

## Install and run

Requirements: Java 17, Maven 3.9+.

```sh
mvn -q package
flink run -c io.winstonsal.flink.DeadLetterSideOutputJob target/flink-deadletter.jar \
  --bootstrap localhost:9092
```

Environment variables `KAFKA_BOOTSTRAP`, `SOURCE_TOPIC`, `VALID_TOPIC`,
`DEADLETTER_TOPIC`, and `CHECKPOINT_DIR` override the defaults.

## Layout

```
pom.xml
src/main/java/io/winstonsal/flink/DeadLetterSideOutputJob.java  job wiring, side output, sinks
src/main/java/io/winstonsal/flink/EventParser.java              validation and parsing
src/main/java/io/winstonsal/flink/DeadLetter.java               dead-letter record type
```

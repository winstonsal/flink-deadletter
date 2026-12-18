# Dead-letter replay filter

`DeadLetterReplayer.java` reads the JSON lines written to `events.deadletter`
and prints the original payloads that match an optional reason filter. Pipe the
output into a producer for `events.raw` to replay fixed or acceptable records.

## Requirements

Java 17 or newer (uses the single-file source launcher, no build step).

## Usage

```sh
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic events.deadletter --from-beginning --timeout-ms 10000 \
  | java replay/DeadLetterReplayer.java --reason "amount must be non-negative" \
  > to-replay.txt

kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic events.raw < to-replay.txt
```

Without `--reason`, every valid dead-letter JSON line is emitted. Malformed
lines are reported on stderr and skipped; the summary line on stderr reports how
many records were scanned and matched.

The job is replay-safe: records produce the same validation outcome when
consumed again, and consumers keyed by the original event id overwrite or
deduplicate downstream as usual.

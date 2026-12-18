package io.winstonsal.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.Optional;

/**
 * Validates events from a Kafka topic and sends rejected records to a dead-letter
 * side output instead of failing the job.
 */
public class DeadLetterSideOutputJob {

    public static final OutputTag<DeadLetter> DEAD_LETTERS =
            new OutputTag<>("dead-letters", TypeInformation.of(DeadLetter.class));

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        String bootstrap = setting(params, "bootstrap", "KAFKA_BOOTSTRAP", "localhost:9092");
        String sourceTopic = setting(params, "source-topic", "SOURCE_TOPIC", "events.raw");
        String validTopic = setting(params, "valid-topic", "VALID_TOPIC", "events.valid");
        String deadLetterTopic = setting(params, "deadletter-topic", "DEADLETTER_TOPIC", "events.deadletter");
        String checkpointDir = setting(params, "checkpoint-dir", "CHECKPOINT_DIR", "");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(30_000L, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5_000L);
        env.getCheckpointConfig().setCheckpointTimeout(60_000L);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(2);
        if (!checkpointDir.isBlank()) {
            env.getCheckpointConfig().setCheckpointStorage(checkpointDir);
        }

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(sourceTopic)
                .setGroupId("flink-deadletter")
                .setStartingOffsets(OffsetsInitializer.committedOffsets(
                        org.apache.kafka.clients.consumer.OffsetResetStrategy.EARLIEST))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> raw = env.fromSource(source, WatermarkStrategy.noWatermarks(), "events-raw")
                .uid("events-raw");

        SingleOutputStreamOperator<String> valid = raw
                .process(new DeadLetterRouter())
                .name("validate")
                .uid("validate");

        DataStream<DeadLetter> deadLetters = valid.getSideOutput(DEAD_LETTERS);

        valid.sinkTo(kafkaSink(bootstrap, validTopic, "flink-deadletter-valid"))
                .name("valid-sink")
                .uid("valid-sink");

        deadLetters
                .map(DeadLetter::toJsonLine)
                .name("dead-letter-json")
                .uid("dead-letter-json")
                .sinkTo(kafkaSink(bootstrap, deadLetterTopic, "flink-deadletter-dead"))
                .name("dead-letter-sink")
                .uid("dead-letter-sink");

        env.execute("flink-deadletter");
    }

    private static KafkaSink<String> kafkaSink(String bootstrap, String topic, String txnPrefix) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix(txnPrefix)
                .build();
    }

    private static String setting(ParameterTool params, String argName, String envName, String fallback) {
        return params.get(argName, System.getenv().getOrDefault(envName, fallback));
    }

    static class DeadLetterRouter extends ProcessFunction<String, String> {

        @Override
        public void processElement(String payload, Context ctx, Collector<String> out) {
            Optional<String> reason = EventParser.validate(payload);
            if (reason.isPresent()) {
                ctx.output(DEAD_LETTERS, new DeadLetter(null, payload, reason.get(), ctx.timestamp() == null
                        ? System.currentTimeMillis()
                        : ctx.timestamp()));
                return;
            }
            EventParser.Event event = EventParser.parse(payload);
            out.collect(event.id() + "|" + event.type() + "|" + event.amount());
        }
    }
}

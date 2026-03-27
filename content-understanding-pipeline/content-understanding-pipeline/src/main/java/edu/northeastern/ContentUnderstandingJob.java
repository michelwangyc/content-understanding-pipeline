package edu.northeastern;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

import java.time.Duration;

public class ContentUnderstandingJob {

    private static final String BOOTSTRAP   = "localhost:9092";
    private static final String TOPIC       = "video-upload-events";
    private static final String GROUP_ID    = "content-understanding-group";

    public static void main(String[] args) throws Exception {

        // ── 1. Execution Environment ──────────────────────────────────────────
        // Entry point for every Flink job
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(3); // one task per ContentType partition

        // ── 2. Kafka Source ───────────────────────────────────────────────────
        KafkaSource<VideoEvent> source = KafkaSource.<VideoEvent>builder()
                .setBootstrapServers(BOOTSTRAP)
                .setTopics(TOPIC)
                .setGroupId(GROUP_ID)
                .setStartingOffsets(OffsetsInitializer.earliest()) // read from beginning
                .setValueOnlyDeserializer(new VideoEventDeserializer())
                .build();

        // ── 3. Watermark Strategy ─────────────────────────────────────────────
        // Extract event time from uploadedAt field
        // Allow up to 3 seconds of out-of-order messages before closing a window
        WatermarkStrategy<VideoEvent> watermarkStrategy = WatermarkStrategy
                .<VideoEvent>forBoundedOutOfOrderness(Duration.ofSeconds(3))
                .withTimestampAssigner((event, recordTimestamp) ->
                        event.getUploadedAt().toEpochMilli());

        DataStream<VideoEvent> stream = env
                .fromSource(source, watermarkStrategy, "Kafka Source")
                .filter((FilterFunction<VideoEvent>) event -> event != null);

        // ── 4. Content-type-aware Routing + Sliding Window Aggregation ────────
        // keyBy: route each event to a task based on ContentType
        // SlidingEventTimeWindows: 10s window, slides every 5s
        // sum(1): count events in each window
        stream
                .keyBy(event -> event.getContentType().name())
                .window(SlidingEventTimeWindows.of(Time.seconds(10), Time.seconds(5)))
                .aggregate(new AggregateFunction<VideoEvent, Tuple2<String, Long>, Tuple2<String, Long>>() {
                    @Override
                    public Tuple2<String, Long> createAccumulator() {
                        return Tuple2.of("", 0L);
                    }
                    @Override
                    public Tuple2<String, Long> add(VideoEvent e, Tuple2<String, Long> acc) {
                        return Tuple2.of(e.getContentType().name(), acc.f1 + 1);
                    }
                    @Override
                    public Tuple2<String, Long> getResult(Tuple2<String, Long> acc) {
                        return acc;
                    }
                    @Override
                    public Tuple2<String, Long> merge(Tuple2<String, Long> a, Tuple2<String, Long> b) {
                        return Tuple2.of(a.f0, a.f1 + b.f1);
                    }
                })
                .print();

        // ── 5. Execute ────────────────────────────────────────────────────────
        env.execute("Content Understanding Pipeline");
    }
}
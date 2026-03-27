package edu.northeastern;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

public class VideoEventProducer {

    private static final String TOPIC       = "video-upload-events";
    private static final String BOOTSTRAP   = "localhost:9092";
    private static final int    TOTAL_EVENTS = 1000;
    private static final int    INTERVAL_MS  = 10;   // ms between sends

    private final KafkaProducer<String, String> producer;
    private final ObjectMapper mapper;
    private final AtomicInteger successCount = new AtomicInteger(0);
    private final AtomicInteger failCount    = new AtomicInteger(0);

    public VideoEventProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,      BOOTSTRAP);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,   StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // Producer Confirms: wait for all in-sync replicas to acknowledge
        // "all" = strongest durability guarantee — face interview question
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        // Retry up to 3 times on transient failures
        props.put(ProducerConfig.RETRIES_CONFIG, 3);

        // Batch sends to improve throughput (16KB batch, 5ms linger)
        props.put(ProducerConfig.BATCH_SIZE_CONFIG,    16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG,     5);

        this.producer = new KafkaProducer<>(props);
        this.mapper   = new ObjectMapper().registerModule(new JavaTimeModule());
    }

    public void run() throws Exception {
        VideoEvent.ContentType[] types = VideoEvent.ContentType.values();
        long startMs = System.currentTimeMillis();

        System.out.printf("Sending %d events to topic [%s]...%n", TOTAL_EVENTS, TOPIC);

        for (int i = 0; i < TOTAL_EVENTS; i++) {
            // Round-robin across content types
            VideoEvent.ContentType type = types[i % types.length];
            VideoEvent event = VideoEvent.create(type, (long)(Math.random() * 60_000));

            String key   = event.getVideoId(); // partition by videoId for even distribution
            String value = mapper.writeValueAsString(event);

            ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, key, value);

            // Async send with callback (Producer Confirms)
            producer.send(record, (metadata, ex) -> {
                if (ex != null) {
                    failCount.incrementAndGet();
                    System.err.println("Send failed: " + ex.getMessage());
                } else {
                    successCount.incrementAndGet();
                }
            });

            if (i % 100 == 0) {
                System.out.printf("  Sent %d / %d events%n", i, TOTAL_EVENTS);
            }

            Thread.sleep(INTERVAL_MS);
        }

        producer.flush(); // ensure all buffered messages are sent
        producer.close();

        long elapsedMs = System.currentTimeMillis() - startMs;
        System.out.printf("%nDone. success=%d fail=%d elapsed=%dms throughput=%.1f msg/s%n",
                successCount.get(), failCount.get(),
                elapsedMs, successCount.get() * 1000.0 / elapsedMs);
    }

    public static void main(String[] args) throws Exception {
        new VideoEventProducer().run();
    }
}
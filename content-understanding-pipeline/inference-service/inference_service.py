import json
import time
import threading
import queue
from kafka import KafkaConsumer, KafkaProducer
import numpy as np
from prometheus_client import start_http_server, Counter, Histogram, Gauge

# ── Configuration ─────────────────────────────────────────────────────────────
BOOTSTRAP_SERVERS = 'localhost:9092'
INPUT_TOPIC       = 'video-upload-events'
OUTPUT_TOPIC      = 'inference-results'
GROUP_ID          = 'inference-service-group'
BATCH_SIZE        = 16      # max messages per inference batch
BATCH_TIMEOUT_MS  = 50      # max wait time to fill a batch (ms)

# ── Fake ONNX Model ───────────────────────────────────────────────────────────
# In production this would be: session = ort.InferenceSession("model.onnx")
# For this project we simulate inference with a lightweight numpy operation
# that mimics the latency and batch behavior of a real model

LABELS = ["safe", "violence", "spam", "adult"]

# ── Prometheus Metrics ────────────────────────────────────────────────────────
MESSAGES_TOTAL = Counter(
    'inference_messages_total',
    'Total number of messages processed by inference service'
)
BATCH_LATENCY = Histogram(
    'inference_batch_latency_ms',
    'Inference batch latency in milliseconds',
    buckets=[0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 50.0]
)
THROUGHPUT = Gauge(
    'inference_throughput_req_per_sec',
    'Current inference throughput in requests per second'
)
BATCH_SIZE_GAUGE = Gauge(
    'inference_batch_size',
    'Size of the last processed batch'
)

def run_inference(batch: list[dict]) -> list[dict]:
    """
    Simulates batch inference on a list of VideoEvents.
    In production: feed feature vectors into ONNX Runtime session.
    Here: deterministic fake scores based on videoId hash.
    """
    results = []
    for event in batch:
        # Simulate feature extraction (normally: text embedding or frame features)
        feature = np.array([
            hash(event['videoId']) % 100 / 100.0,
            event['durationMs'] / 60000.0,
        ], dtype=np.float32)

        # Simulate model forward pass (normally: session.run(...))
        # Use softmax-like normalization to produce confidence scores
        raw_scores = np.abs(np.sin(np.arange(1, len(LABELS) + 1) * feature[0] + feature[1]))
        scores = raw_scores / raw_scores.sum()

        predicted_label = LABELS[int(np.argmax(scores))]
        confidence = float(np.max(scores))

        results.append({
            'videoId':        event['videoId'],
            'contentType':    event['contentType'],
            'predictedLabel': predicted_label,
            'confidence':     round(confidence, 4),
            'inferredAt':     time.time()
        })
    return results


# ── Batch Inference Worker ────────────────────────────────────────────────────
class InferenceWorker(threading.Thread):
    """
    Pulls messages from a shared queue, accumulates them into batches,
    runs inference, and publishes results back to Kafka.

    Key design: batch inference decouples ingestion latency from inference
    latency — the consumer never blocks waiting for the model.
    """

    def __init__(self, request_queue: queue.Queue, producer: KafkaProducer):
        super().__init__(daemon=True)
        self.q        = request_queue
        self.producer = producer
        self.total_inferred = 0
        self.total_batches  = 0
        self.start_time     = time.time()

    def run(self):
        while True:
            batch = []
            deadline = time.time() + BATCH_TIMEOUT_MS / 1000.0

            # Accumulate up to BATCH_SIZE messages or until timeout
            while len(batch) < BATCH_SIZE and time.time() < deadline:
                try:
                    msg = self.q.get(timeout=max(0, deadline - time.time()))
                    batch.append(msg)
                except queue.Empty:
                    break

            if not batch:
                continue

            # Run inference on the batch
            t0 = time.time()
            results = run_inference(batch)
            latency_ms = (time.time() - t0) * 1000

            # Publish results to Kafka
            for r in results:
                self.producer.send(OUTPUT_TOPIC, value=r)
            self.producer.flush()

            self.total_inferred += len(batch)
            self.total_batches  += 1
            elapsed = time.time() - self.start_time
            throughput = self.total_inferred / elapsed if elapsed > 0 else 0

            # Update Prometheus metrics
            MESSAGES_TOTAL.inc(len(batch))
            BATCH_LATENCY.observe(latency_ms)
            THROUGHPUT.set(throughput)
            BATCH_SIZE_GAUGE.set(len(batch))

            print(f"[Inference] batch={len(batch)} latency={latency_ms:.1f}ms "
                  f"throughput={throughput:.1f} req/s "
                  f"total={self.total_inferred}")


# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    print("Starting inference service...")

    # Start Prometheus metrics server on port 8000
    start_http_server(8000)
    print("Prometheus metrics available at http://localhost:8000/metrics")

    # Shared queue between Kafka consumer thread and inference worker
    request_queue = queue.Queue(maxsize=1000)

    # Kafka Producer for results
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    # Start inference worker thread
    worker = InferenceWorker(request_queue, producer)
    worker.start()
    print(f"Inference worker started (batch_size={BATCH_SIZE}, "
          f"timeout={BATCH_TIMEOUT_MS}ms)")

    # Kafka Consumer — reads video upload events
    consumer = KafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset='latest',   # only process new messages
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )
    print(f"Consuming from [{INPUT_TOPIC}], publishing to [{OUTPUT_TOPIC}]")

    for msg in consumer:
        event = msg.value
        try:
            request_queue.put_nowait(event)
        except queue.Full:
            print("[WARNING] Request queue full — dropping message")


if __name__ == '__main__':
    main()
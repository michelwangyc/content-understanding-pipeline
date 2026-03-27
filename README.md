# Content Understanding Pipeline

A real-time content understanding pipeline simulating large-scale video platform infrastructure, built with Apache Kafka, Apache Flink, and a Python-based async batch inference service.

## Architecture
```
Video Event Producer (Java)
        ↓
    Kafka Topic (3 Partitions)
        ↓
  Flink Stream Processor (Java)
  Sliding Window Aggregation + Watermark
        ↓
Inference Service (Python)
  Async Batch Inference + ONNX Runtime
        ↓
  Kafka Results Topic
        ↓
  Prometheus Metrics (localhost:8000)
```

## Tech Stack

- **Apache Kafka** — message queue, 3-partition topic, producer with `acks=all` and batch configuration
- **Apache Flink** — streaming jobs with Sliding Window aggregation, Watermark-based out-of-order handling, keyBy routing
- **Python** — async batch inference service with shared queue, decoupled from Kafka consumer
- **Prometheus** — instrumented metrics: throughput, batch latency histogram, message counter
- **Docker Compose** — local Kafka + ZooKeeper + Kafka UI setup
- **Java 17 / Maven**

## Performance

| Metric | Value |
|--------|-------|
| Producer throughput | 81 msg/s |
| Inference throughput | 45.9 req/s |
| Avg batch latency | 0.38ms |
| P96 batch latency | < 1ms |
| Flink parallelism | 3 Tasks (1:1 with Kafka partitions) |

## Getting Started

### Prerequisites
- Docker Desktop
- Java 17+
- Python 3.9+

### Start Kafka
```bash
docker-compose up -d
```

### Run Flink Job
```bash
# In IntelliJ, run ContentUnderstandingJob.main()
```

### Run Producer
```bash
# In IntelliJ, run VideoEventProducer.main()
```

### Run Inference Service
```bash
cd inference-service
pip install -r requirements.txt
python inference_service.py
```

### View Metrics
```
http://localhost:8000/metrics
```

## Key Design Decisions

- **Partition key = videoId (UUID)** instead of contentType, to ensure even distribution across 3 partitions and prevent Watermark stall
- **Watermark = 3 seconds** bounded out-of-orderness, balancing latency and accuracy for real-time content moderation
- **Batch inference with 50ms timeout** — decouples ingestion rate from inference latency, prevents consumer backpressure under bursty workloads
- **acks=all** on producer — strongest durability guarantee, ensures no message loss
```

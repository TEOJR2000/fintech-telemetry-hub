# Real-Time Enterprise FinTech & Operations Telemetry Hub

A locally runnable event-driven platform that combines Kafka ingestion, Schema Registry governance, stateful Flink stream processing, PostgreSQL serving, and a live Streamlit dashboard.

## Architecture

```mermaid
flowchart LR
    P[Python Producer] -->|account_id key| K[(Kafka KRaft)]
    SR[Schema Registry] --- K
    K --> PM[payment-transactions]
    K --> UA[user-activity-logs]
    K --> AP[account-profiles]
    PM --> FW[PyFlink Stateful Job]
    UA --> FW
    AP --> FW
    FW -->|late/duplicate| DLQ[payment-transactions-dlq]
    FW -->|1-minute metrics| PG[(PostgreSQL)]
    FW -->|velocity/session topics| KO[Output Kafka Topics]
    PG --> ST[Streamlit Dashboard]
```

## Services

| Service | Local endpoint |
| --- | --- |
| Kafka broker | `localhost:29092` |
| Schema Registry | `http://localhost:8081` |
| Flink Dashboard | `http://localhost:8082` |
| Streamlit | `http://localhost:8501` |
| PostgreSQL | `localhost:5432` |

## Run locally

```powershell
docker compose up --build
```

Open the Flink dashboard, Kafka producer logs, PostgreSQL, or Streamlit:

```powershell
docker compose ps
docker compose logs -f producer
docker compose logs -f flink-job
```

Stop and remove containers and demo volumes:

```powershell
docker compose down -v
```

## Credential competency map

### Data Streaming Engineer Foundations

| Competency | Implementation |
| --- | --- |
| KRaft broker operation | Single-node Kafka broker in KRaft mode with no ZooKeeper |
| Event keying and ordering | `account_id` Kafka keys preserve per-account key-partition ordering |
| Durable delivery | `acks=all`, idempotent producer configuration, retries, and batching |
| Consumer groups | Separate Flink consumer groups for payments, profiles, and activity |
| Schema governance | JSON Schemas registered with backward compatibility for all three subjects |
| Compacted reference data | `account-profiles` cleanup policy is `compact` |
| Delivery safety | Flink Kafka sinks use exactly-once delivery and transactional IDs |
| Topic isolation | Dedicated DLQ and window/alert output topics |
| Synthetic load and failure data | Producer emits late events and duplicates while validating schemas |

### Apache Flink competencies

| Competency | Implementation |
| --- | --- |
| Event-time processing | Timestamp assigners extract `event_time` or `updated_at` |
| Watermarks | 30-second bounded-out-of-orderness policy |
| Late/DLQ routing | Malformed, duplicate, and late payment events use the output-tag DLQ |
| Tumbling windows | 1-minute regional transaction count and total/average amount |
| Sliding windows | 5-minute account window with a 1-minute slide |
| Session windows | Dynamic 15-minute web or 30-minute mobile inactivity gaps |
| Stateful enrichment | Keyed profile state is TTL-backed and updated from the compacted profile topic |
| State TTL | Profile and deduplication state expire after 24 hours |
| Checkpointing | Incremental RocksDB state, 30-second exactly-once checkpoints |
| Restart handling | Failure-rate restart strategy configured in the JobManager |
| PostgreSQL serving | Idempotent upserts make the regional sink replay-safe |

## Test

Run the dependency-light unit tests on the host:

```powershell
python -m unittest discover -s tests -p "test_pipeline.py" -v
```

The PyFlink integration test is automatically enabled when `pyflink` is available. In this project, the normal integration environment is the Flink Docker container.

## Implementation boundaries

- Kafka source offsets start at the latest position for local demo restarts. Change `KafkaOffsetsInitializer.latest()` to `earliest()` in `flink_job/flink_streaming_job.py` to replay existing data.
- The custom PostgreSQL sink is replay-safe through primary-key upserts, while Kafka output sinks use Flink exactly-once transactions.
- Docker and a live Flink cluster are not available in the current VS Code environment, so container startup and cross-service network behavior require local Docker validation.

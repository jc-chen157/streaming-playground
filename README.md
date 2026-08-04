# Streaming Playground

A local, observable playground for learning modern streaming systems. The first slice uses Apache Kafka, Apache Flink, Avro, Apicurio Registry, Java, Go, and OpenTelemetry around a small e-commerce order stream.

## Architecture

```text
HTTP/demo traffic
      |
      v
Go order generator --Avro--> Kafka orders topic
                                  |
                                  v
                         Java Flink analytics
                           |              |
                           v              v
                    analytics topic    DLQ topic

Go + Kafka + Flink --OTLP--> OpenTelemetry Collector --> Grafana OTEL LGTM
```

The stack is deliberately local-development oriented: Kafka uses one combined KRaft broker/controller, Apicurio uses KafkaSQL storage, and Grafana OTEL LGTM is an all-in-one observability backend.

## Technology versions

Versions live in [`.env.example`](./.env.example) and are pinned rather than using moving tags. Flink 2.2.1 is intentional: Flink 2.3 is newer, but Kafka connector 5.0.0 currently supports Flink 2.1 and 2.2. Java 17 is the supported Flink runtime used inside containers.

Avro is the source-of-truth event format. Checked-in `.avsc` files generate Java records and the Go producer registers the same schema through Apicurio's Confluent-compatible API. Protobuf is reserved for a later cross-language comparison.

## Prerequisites

- Docker Desktop or Docker Engine with Compose v2
- At least 6 GB of memory available to Docker for the full stack
- `curl` for the demo and smoke commands
- Go 1.26+ and Maven 3.9+ only when running tests directly on the host

The published images used here support ARM64 and AMD64. If Docker hangs while reading a credential helper for public images, fix the local Docker credential configuration before retrying.

## Start

```bash
cp .env.example .env
make up
make demo
make smoke
```

`make up` builds the Go and Flink images, starts the infrastructure, waits for health checks, and submits the Flink job. `make demo` publishes deterministic sample orders. `make smoke` checks both the analytics and business-rejection paths.

## Local endpoints

| Surface | URL | Purpose |
| --- | --- | --- |
| Order generator | http://localhost:8088 | HTTP orders, demo traffic, health |
| Flink UI | http://localhost:8081 | jobs, checkpoints, backpressure |
| Apicurio API | http://localhost:8085 | schemas and compatibility |
| Grafana | http://localhost:3000 | metrics and traces (`admin` / `admin`) |
| Kafka UI | http://localhost:8089 | topics, records, consumer groups |

Useful commands:

```bash
make ps
make logs
make test
make down
```

`make reset` is intentionally separate because it deletes all named playground volumes.

## HTTP examples

Publish one order:

```bash
curl --fail-with-body -X POST http://localhost:8088/orders \
  -H 'content-type: application/json' \
  -d '{
    "orderId":"018f44d8-a2d3-7d91-8a77-a16c8f35c331",
    "customerId":"018f44d8-a2d3-7d91-8a77-a16c8f35c332",
    "occurredAt":"2026-08-02T18:00:00Z",
    "currency":"CAD",
    "items":[{
      "productId":"coffee-001",
      "category":"beverages",
      "quantity":2,
      "unitPriceMinor":1299
    }]
  }'
```

Create ten deterministic demo orders:

```bash
curl --fail-with-body -X POST 'http://localhost:8088/demo?count=10'
```

The development-only `/demo/invalid` endpoint publishes a syntactically valid Avro order with an invalid quantity so the Flink DLQ route can be observed.

## Event contracts

| Topic | Key | Avro record | Partitions |
| --- | --- | --- | --- |
| `ecommerce.orders.v1` | `orderId` | `OrderCreatedV1` | 3 |
| `ecommerce.order-analytics.v1` | window/category | `OrderAnalyticsV1` | 3 |
| `ecommerce.orders.dlq.v1` | original event ID | `OrderRejectedV1` | 1 |

Money is stored in integer minor units. Event timestamps are UTC. W3C trace context is carried in Kafka headers rather than business fields. Registry subjects use `<topic>-value` and backward-transitive compatibility.

Malformed bytes cannot be decoded into an Avro record and therefore fail the source rather than reaching the business DLQ. The DLQ is for successfully decoded events that violate business rules.

## Observability

- The Go producer exports publish counts, failures, latency, and HTTP traces through OTLP.
- Kafka exports selected broker and JVM metrics through the Prometheus JMX Exporter in OTLP mode.
- Flink exports runtime and custom job metrics with its matching OpenTelemetry reporter plugin.
- The Collector provides a single vendor-neutral gateway and forwards signals to the local LGTM backend.
- Services log structured messages to container stdout. Full container-log collection into Loki is a later slice.

Avoid high-cardinality telemetry: event, order, and customer identifiers are not metric labels.

## Repository layout

```text
contracts/ecommerce/                 Avro source-of-truth contracts
producers/order-generator-go/        Go HTTP/demo Kafka producer
jobs/flink/order-analytics-java/      Java Flink streaming job
infra/kafka/                          Kafka image, JMX, topic bootstrap
infra/flink/                          Flink image and runtime configuration
infra/otel/                           Collector gateway configuration
infra/grafana/                        provisioned learning dashboard
scripts/                              bounded end-to-end verification
```


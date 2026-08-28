# Transit Pulse — local infrastructure

Everything the app needs but isn't the app. Kafka, Schema Registry, Kafka Connect,
Postgres, Kafka UI, Prometheus and Grafana all run in Docker; the three Spring Boot
services run on your **host** via `mvn spring-boot:run` and connect over `localhost`.

## Start

Run from the repository root:

```bash
docker compose -f docker/docker-compose.yml up -d
```

Watch it come up (Connect is the slow one — see Troubleshooting):

```bash
docker compose -f docker/docker-compose.yml ps
docker compose -f docker/docker-compose.yml logs -f connect
```

Then start the services on the host, each in its own terminal:

```bash
mvn -pl ingest-service   spring-boot:run   # :8091
mvn -pl delay-processor  spring-boot:run   # :8092
mvn -pl alert-service    spring-boot:run   # :8090
```

### Or run the services in Docker too

`docker-compose.apps.yml` is an overlay that adds the three services as containers, built from the
shared multi-stage [`Dockerfile`](Dockerfile). Use it for a one-command demo, or when the host JVM
cannot open a local socket (see the environment note in the root README).

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.apps.yml up -d --build
```

The published ports are identical either way, so every URL below works unchanged. Inside the
network the services use `kafka:29092`, not `localhost:9092` — the same listener distinction
explained in the compose file.

## What's in the stack

| Service | Host URL | Purpose |
| --- | --- | --- |
| Kafka | `localhost:9092` | Single broker, KRaft mode (no ZooKeeper). Bootstrap server for the host apps. |
| Schema Registry | http://localhost:8081 | Avro schemas for the `transit.*` topics. |
| Kafka Connect | http://localhost:8083 | Runs the JDBC sink into Postgres. |
| PostgreSQL 16 | `localhost:5432` | DB `transitpulse`, user/password `transit` / `transit`. |
| Kafka UI | http://localhost:8080 | Browse topics, messages, schemas and connectors. |
| Prometheus | http://localhost:9090 | Scrapes the three host apps every 10s. |
| Grafana | http://localhost:3000 | Anonymous Admin login, Prometheus pre-provisioned. |

Ports **8090 / 8091 / 8092** are deliberately left free — they belong to the host apps.

Inside the Docker network the addresses are different: `kafka:29092`,
`http://schema-registry:8081`, `http://connect:8083`, `postgres:5432`. Use those
in any config that runs in a container, and `localhost:<published port>` in
anything that runs on your machine.

## Register the JDBC sink connector

The connector isn't created automatically. Once Connect is healthy
(`curl http://localhost:8083/connectors` returns `[]` instead of refusing the
connection), POST the config:

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @docker/connect/route-delay-sink.json
```

Check it:

```bash
curl -s http://localhost:8083/connectors/route-delay-sink/status | jq
```

You want `"state": "RUNNING"` for both the connector and its single task. Rows
then land in `route_delay_history`:

```bash
docker exec -it transit-postgres \
  psql -U transit -d transitpulse -c "SELECT route_no, window_start, avg_delay_seconds FROM route_delay_history ORDER BY window_start DESC LIMIT 10;"
```

To update the config after editing the JSON, `PUT` just the inner `config` object
to `http://localhost:8083/connectors/route-delay-sink/config`, or delete and
re-POST:

```bash
curl -X DELETE http://localhost:8083/connectors/route-delay-sink
```

## Inspecting topics

```bash
# List topics
docker exec -it transit-kafka kafka-topics --bootstrap-server localhost:9092 --list

# Describe one
docker exec -it transit-kafka kafka-topics --bootstrap-server localhost:9092 \
  --describe --topic transit.route-delays.v1

# Tail messages (Avro values, so use the Avro console consumer in schema-registry)
docker exec -it transit-schema-registry kafka-avro-console-consumer \
  --bootstrap-server kafka:29092 \
  --property schema.registry.url=http://schema-registry:8081 \
  --topic transit.route-delays.v1 --from-beginning

# Consumer group lag
docker exec -it transit-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 --describe --group transit-delay-processor
```

Auto topic creation is **off** — topics are declared by the application. If a
producer fails with `UNKNOWN_TOPIC_OR_PARTITION`, the app hasn't created that
topic yet (or the name has a typo); don't "fix" it by enabling auto-create.

## Tear down

```bash
# Stop containers, keep data
docker compose -f docker/docker-compose.yml down

# Stop and wipe volumes: Kafka log dirs, Postgres data, Prometheus TSDB, Grafana
docker compose -f docker/docker-compose.yml down -v
```

`down -v` is the reset button. It also re-runs `postgres/init.sql` on the next
start, since that only executes when the data directory is empty. If you wipe the
Kafka volume you should also delete the local Kafka Streams state directory
(`delay-processor/.kafka-streams-state`) so the topology doesn't try to restore
against offsets that no longer exist.

## Troubleshooting

### 1. Host apps can't reach Kafka (`localhost:9092` connects, then times out)

Almost always advertised listeners. The broker accepts your TCP connection on
9092, then replies with the address from `KAFKA_ADVERTISED_LISTENERS` and the
client reconnects *there*. If it hands back `kafka:29092`, your host has no idea
what `kafka` is, and the producer sits there until `max.block.ms` expires —
often with a misleading `TimeoutException: Topic ... not present in metadata`.

This stack runs two data listeners for exactly that reason:

- `EXTERNAL` → advertised as `localhost:9092`, published to the host. Use this
  from the Spring Boot apps, your IDE, `kafkacat`, anything outside Docker.
- `INTERNAL` → advertised as `kafka:29092`, network-only. Use this from
  schema-registry, connect and kafka-ui.

Verify what the broker is actually advertising:

```bash
docker exec -it transit-kafka kafka-broker-api-versions \
  --bootstrap-server localhost:9092 | head -1
docker exec -it transit-kafka cat /etc/kafka/kafka.properties | grep -i listener
```

If you changed `CLUSTER_ID` without wiping the volume, the broker will instead
refuse to start with an "Invalid cluster.id" / log dir mismatch error — that
needs `down -v`.

### 2. Connect is unhealthy or the sink class isn't found

On a cold start Connect downloads the JDBC connector from Confluent Hub before it
launches, which takes **two to three minutes** on a normal connection. During that
window port 8083 refuses connections, the healthcheck reports `starting`, and
anything with `depends_on: connect` waits. That's expected — the healthcheck has a
180s `start_period` to cover it.

Follow the install:

```bash
docker compose -f docker/docker-compose.yml logs -f connect
```

You're waiting for `[connect] plugin installed, starting Kafka Connect...`
followed by `Kafka Connect started`.

If registering the connector fails with
`Failed to find any class that implements Connector ... JdbcSinkConnector`, the
plugin didn't install or isn't on the path. Confirm both:

```bash
docker exec -it transit-connect ls /usr/share/confluent-hub-components
curl -s http://localhost:8083/connector-plugins | grep -i jdbc
```

`CONNECT_PLUGIN_PATH` must list `/usr/share/confluent-hub-components` alongside
`/usr/share/java` — dropping either one makes the connector invisible. A failed
download (no network, Hub rate limit) leaves the directory empty; restart the
container to retry: `docker compose -f docker/docker-compose.yml restart connect`.

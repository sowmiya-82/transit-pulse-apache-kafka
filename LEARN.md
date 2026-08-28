# Learning Kafka with Transit Pulse

The [README](README.md) describes this project to someone **evaluating** it. This file is for
someone **learning Kafka** from it.

You do not need to understand the whole system to start. Each lesson below is small, has a real
file to open, and a command you can run to watch the idea actually happen. Work through them in
order — every lesson only uses what came before it.

**Prerequisites:** you can read Java. You do not need to know Kafka, Avro, or Spring.

---

## Contents

- [First: what is Kafka, actually?](#first-what-is-kafka-actually)
- [What this project does, in five steps](#what-this-project-does-in-five-steps)
- [Set up once](#set-up-once)
- **Level 1 — The log**
  - [1.1 Topics](#11-topics)
  - [1.2 Partitions](#12-partitions)
  - [1.3 Offsets](#13-offsets)
  - [1.4 Keys, and why they decide ordering](#14-keys-and-why-they-decide-ordering)
- **Level 2 — Writing (producers)**
  - [2.1 A producer, minimally](#21-a-producer-minimally)
  - [2.2 acks — how sure do you want to be?](#22-acks--how-sure-do-you-want-to-be)
  - [2.3 Idempotence — retries without duplicates](#23-idempotence--retries-without-duplicates)
  - [2.4 Batching and compression](#24-batching-and-compression)
  - [2.5 Schemas — Avro and the Schema Registry](#25-schemas--avro-and-the-schema-registry)
- **Level 3 — Reading (consumers)**
  - [3.1 A consumer, minimally](#31-a-consumer-minimally)
  - [3.2 Consumer groups — the thing that makes Kafka scale](#32-consumer-groups--the-thing-that-makes-kafka-scale)
  - [3.3 Committing offsets, and what "at-least-once" costs you](#33-committing-offsets-and-what-at-least-once-costs-you)
  - [3.4 Poison records, retries and dead letter topics](#34-poison-records-retries-and-dead-letter-topics)
- **Level 4 — Kafka Streams**
  - [4.1 KStream vs KTable](#41-kstream-vs-ktable)
  - [4.2 Log compaction — a topic that behaves like a table](#42-log-compaction--a-topic-that-behaves-like-a-table)
  - [4.3 Event time vs processing time](#43-event-time-vs-processing-time)
  - [4.4 Rekeying and repartitioning](#44-rekeying-and-repartitioning)
  - [4.5 Windows and aggregation](#45-windows-and-aggregation)
  - [4.6 Suppression — waiting for a final answer](#46-suppression--waiting-for-a-final-answer)
  - [4.7 State stores and changelogs](#47-state-stores-and-changelogs)
  - [4.8 Exactly-once](#48-exactly-once)
  - [4.9 Interactive queries](#49-interactive-queries)
- **Level 5 — The ecosystem**
  - [5.1 Kafka Connect](#51-kafka-connect)
- [Concept → file index](#concept--file-index)
- [Where to go next](#where-to-go-next)

---

## First: what is Kafka, actually?

Forget "streaming platform" for a moment. Kafka is a **file you can only append to**, that many
programs can write to and many can read from, over a network.

That is genuinely most of it. Three consequences follow, and they are the reason Kafka exists:

1. **Reading does not delete.** Ten different programs can read the same records without
   interfering with each other. A queue usually hands a message to one consumer and forgets it;
   Kafka keeps it until its retention expires.
2. **You can re-read from any point.** Fix a bug, rewind, replay last week. This is why Kafka is
   used as a system of record and not just as plumbing.
3. **Order is guaranteed, but only within one partition.** More on that in [1.2](#12-partitions).
   Nearly every confusing Kafka bug traces back to this sentence.

Vocabulary, all at once, so nothing later surprises you:

| Word | Means |
|---|---|
| **record** | one message: a key, a value, a timestamp, some headers |
| **topic** | a named log — e.g. `transit.stop-arrivals.v1` |
| **partition** | a topic is split into N of these; each is an independent ordered log |
| **offset** | a record's position number within its partition. Starts at 0, never reused |
| **producer** | a program that appends records |
| **consumer** | a program that reads records |
| **consumer group** | a team of consumers that split the partitions between them |
| **broker** | one Kafka server. A **cluster** is several of them |

---

## What this project does, in five steps

Before any Kafka detail, the plot:

```text
  ① A bus in Chennai moves. MTC's API knows roughly where it is.
              │
              ▼
  ② ingest-service asks that API every 30 seconds.          ← this is a PRODUCER
              │   writes one small record per bus arrival
              ▼
  ③ Kafka stores those records in a topic, for 7 days.      ← this is THE LOG
              │   nothing is computed here; it just holds them
              ▼
  ④ delay-processor does the maths.                         ← this is STREAM PROCESSING
              │   "route 29C averaged 26 min late between 15:00 and 15:15"
              ▼
  ⑤ alert-service tells a commuter.                         ← this is a CONSUMER
```

That is the whole system. The [README's diagram](README.md#architecture) is the same five steps
with every detail filled in — come back to it after Level 4 and it will read easily.

**Why is Kafka in the middle at all?** Step ② and step ④ could just call each other directly. They
don't, because with the log in between: the maths can be rerun over last week's data without
re-fetching it; a second consumer can be added without touching the producer; and if the processor
is down for an hour, nothing is lost — it catches up.

---

## Set up once

Start the infrastructure only (you do not need the services running for Level 1):

```bash
docker compose -f docker/docker-compose.yml up -d
```

Two things to open in a browser and leave open:

- **Kafka UI — http://localhost:8080** — click through topics and messages. For learning, this is
  more useful than any command below.
- **Grafana — http://localhost:3000**

Every `docker exec` command in this guide talks to the broker at `kafka:29092`. That is Kafka's
address *inside* the Docker network. From your own machine the address is `localhost:9092`. This
trips up everyone once; [`docker-compose.yml:56`](docker/docker-compose.yml:56) explains why there
are two.

When you want data flowing, also start the three services — see
[Running it](README.md#quick-start) in the README.

---

# Level 1 — The log

## 1.1 Topics

**In one sentence:** a topic is a named, append-only log.

**In this project:** there are six. They are declared in code rather than created automatically,
so the layout is reviewable:

**Look at** → [`KafkaTopicsConfig.java`](ingest-service/src/main/java/in/transitpulse/ingest/config/KafkaTopicsConfig.java)

Notice each topic gets a deliberate **retention**: raw positions 3 days, arrivals 7 days, alerts
30 days. Retention is how long Kafka keeps a record before deleting it. It is not "how long until
someone reads it" — records are deleted on schedule whether or not anyone read them.

**Try it:**

```bash
docker exec transit-kafka kafka-topics --bootstrap-server kafka:29092 --list
```

You will see the six `transit.*` topics, plus internal ones like `__consumer_offsets`. Kafka uses
its own topics to store its own bookkeeping — that is not a trick, it is genuinely the same
mechanism.

---

## 1.2 Partitions

**In one sentence:** a topic is split into partitions, and **each partition is a separate ordered
log** — there is no ordering *between* partitions.

This is the single most important idea in Kafka. Partitions are why it scales: six partitions can
be read by six consumers at once. They are also why "Kafka guarantees ordering" is a half-truth.

**In this project:** most topics have 6 partitions.

**Look at** → [`KafkaTopicsConfig.java:24`](ingest-service/src/main/java/in/transitpulse/ingest/config/KafkaTopicsConfig.java:24) —
and read that comment. Partition count is the one setting that is painful to change later, because
raising it re-hashes keys and breaks per-key ordering across the change.

The dead letter topic gets **1** partition instead of 6. Ask yourself why before reading on —
the answer is that it holds very little data and you want to read all of it in order when
investigating.

**Try it:**

```bash
docker exec transit-kafka kafka-topics --bootstrap-server kafka:29092 --describe --topic transit.stop-arrivals.v1
```

Six lines, one per partition, each with a leader.

---

## 1.3 Offsets

**In one sentence:** every record has an offset — its position in its partition — and a consumer's
only real state is "which offset am I up to".

Offsets start at 0 and never go backwards or get reused. "Partition 3, offset 91,204" identifies
exactly one record forever.

A consumer that crashes and restarts asks Kafka "where was I?" and continues. That stored position
is called the **committed offset**, and it lives in the `__consumer_offsets` topic.

**Try it** — read the five oldest records in a topic, showing where each one lives:

```bash
docker exec transit-kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic transit.route-delays.v1 --from-beginning --max-messages 5 --property print.key=true --property print.partition=true --property print.offset=true
```

The **values will look like binary garbage**. That is correct and it is your first sighting of
[2.5](#25-schemas--avro-and-the-schema-registry) — these values are Avro, not text.

---

## 1.4 Keys, and why they decide ordering

**In one sentence:** a record's key decides its partition (`hash(key) % partitions`), which means
**all records with the same key land in the same partition, and therefore stay in order relative
to each other**.

That is the whole reason keys matter. A key is not an id for lookups — Kafka never looks records
up by key. A key is a routing and ordering decision.

**In this project:** arrivals are keyed by `vehicleId`, not `routeId`.

**Look at** → [`Topics.java`](transit-common/src/main/java/in/transitpulse/common/Topics.java) —
the javadoc on each constant states the key and the reason.

Why vehicle? Because the deduplication in [4.7](#47-state-stores-and-changelogs) needs every
observation of *the same bus* to arrive in order, at the same consumer. Keying by route would
scatter one bus's reports across partitions and that guarantee would vanish.

But delay is a property of a **route**, not a bus — so later the topology has to change the key.
That is [4.4](#44-rekeying-and-repartitioning), and it is not free.

> **The lesson to carry:** choosing a key means choosing what stays ordered and what scales
> independently. It is the first design decision in any Kafka system and the hardest to reverse.

---

# Level 2 — Writing (producers)

## 2.1 A producer, minimally

A producer needs three things: where the broker is, how to turn your key into bytes, and how to
turn your value into bytes. Everything else is tuning.

**Look at** → [`KafkaProducerConfig.java`](ingest-service/src/main/java/in/transitpulse/ingest/config/KafkaProducerConfig.java)

Read it top to bottom — every setting has a comment saying why. The next three lessons unpack the
three that matter most.

---

## 2.2 acks — how sure do you want to be?

**In one sentence:** `acks` controls how many replicas must have the record before the broker says
"got it".

| Setting | Meaning | Risk |
|---|---|---|
| `acks=0` | don't wait at all | fast; silently loses data |
| `acks=1` | the leader has it | leader dies before replicas copy it → lost |
| `acks=all` | every in-sync replica has it | slowest; loses nothing |

**In this project:** `acks=all`
([`KafkaProducerConfig.java:47`](ingest-service/src/main/java/in/transitpulse/ingest/config/KafkaProducerConfig.java:47)).

Note this only *means* something with more than one replica. The dev stack runs a single broker
with `replication.factor=1`, so there is nothing to replicate to — the setting is there so that
moving to a real 3-broker cluster is a config change, not a correctness change.

---

## 2.3 Idempotence — retries without duplicates

**The problem:** a producer sends a record, the broker writes it, then the acknowledgement is lost
on the way back. The producer assumes failure and retries. Now the record is in the log **twice**.

**The fix:** `enable.idempotence=true`. The producer tags each batch with a producer id and a
sequence number, and the broker discards a batch it has already seen.

**In this project:**
[`KafkaProducerConfig.java:51`](ingest-service/src/main/java/in/transitpulse/ingest/config/KafkaProducerConfig.java:51).

Read the comment there carefully — it notes that idempotence also pins `max.in.flight` to 5 and
retries to `MAX_VALUE`, and that this is what **preserves per-key ordering**. Without it, a retried
batch can land *after* a batch that was sent later, silently reordering your records.

> Idempotence protects against duplicates **caused by producer retries**. It does not protect
> against your application calling `send()` twice. Different problem, different fix — see
> [3.3](#33-committing-offsets-and-what-at-least-once-costs-you).

---

## 2.4 Batching and compression

**In one sentence:** producers do not send one record per network call — they fill a buffer and
send it as a batch.

Two knobs: `linger.ms` (how long to wait for the batch to fill) and `batch.size` (how big before
sending anyway). `linger.ms=0` means "send immediately", which sounds good and usually gives you
worse throughput *and* worse compression.

**In this project:** `linger.ms=20`, `batch.size=64KB`, `compression=snappy`
([`KafkaProducerConfig.java:56-58`](ingest-service/src/main/java/in/transitpulse/ingest/config/KafkaProducerConfig.java:56)).

The reasoning is in the comment: the feed arrives in bursts of a few hundred records, so 20ms of
waiting collects a real batch. Compression applies to the whole batch, so bigger batches compress
better — Avro records from the same topic look very similar to each other.

---

## 2.5 Schemas — Avro and the Schema Registry

Remember the binary garbage in [1.3](#13-offsets)? Here is why.

Kafka itself stores **only bytes**. It does not know or care what your records mean. So producers
and consumers must agree on a format — and if they ever disagree, the consumer breaks at 3am.

**Avro** is a compact binary format where the schema is defined separately from the data. The
**Schema Registry** is a service that stores those schemas and gives each one an id. A record on
the wire is then: `[magic byte][schema id][compact binary data]` — no field names repeated in
every record, which is why it is so much smaller than JSON.

**In this project:** schemas live in
[`transit-common/src/main/avro`](transit-common/src/main/avro) as `.avsc` files, and Maven
generates Java classes from them at build time. That is why `StopArrival.java` does not exist in
the source tree but compiles fine.

**Try it** — list the registered schemas:

```bash
curl http://localhost:8081/subjects
```

Then read a topic *with* schema support, and watch the garbage turn into JSON:

```bash
docker exec transit-schema-registry kafka-avro-console-consumer --bootstrap-server kafka:29092 --property schema.registry.url=http://schema-registry:8081 --topic transit.delay-alerts.v1 --from-beginning --max-messages 5
```

**Schema evolution** is the point of all this. You will want to add a field one day, while old
consumers are still running. The rule: add fields as **nullable with a default**, and old
consumers keep working. Open any `.avsc` here and you will see that pattern used deliberately.

---

# Level 3 — Reading (consumers)

## 3.1 A consumer, minimally

**Look at** →
[`DelayAlertListener.java`](alert-service/src/main/java/in/transitpulse/alert/application/DelayAlertListener.java)

The `@KafkaListener` annotation hides the loop, but underneath every Kafka consumer is the same
thing: `poll()` for a batch, process it, commit your position, repeat.

Config lives in
[`KafkaConsumerConfig.java`](alert-service/src/main/java/in/transitpulse/alert/config/KafkaConsumerConfig.java).
One setting to notice now: `auto.offset.reset=earliest`. It decides what a **brand new** consumer
group does — start from the beginning (`earliest`) or from now (`latest`). It has no effect at all
once the group has a committed offset, which is a very common source of "why didn't my setting do
anything".

---

## 3.2 Consumer groups — the thing that makes Kafka scale

**In one sentence:** consumers with the same `group.id` form a team, and Kafka splits the
partitions between them so each partition is read by exactly one member.

This gives you two behaviours from one mechanism:

- **Scaling:** 6 partitions, 1 consumer → it reads all 6. Start a second → they get 3 each. This
  is automatic, and it is called a **rebalance**.
- **Fan-out:** a *different* group reading the same topic gets its **own copy** of everything, and
  its own offsets. This is how the Connect sink and a service can both read `route-delays` without
  competing.

**The ceiling:** more consumers in a group than partitions means the extras sit idle. Partition
count is your maximum parallelism.

**In this project:** the group is `transit-alert-service`, pinned in
[`application.yml`](alert-service/src/main/resources/application.yml). The listener runs with
`concurrency=3` — three threads, so three of the six partitions' worth of parallelism
([`KafkaConsumerConfig.java:84`](alert-service/src/main/java/in/transitpulse/alert/config/KafkaConsumerConfig.java:84)).

**Try it — this is the best experiment in this guide:**

```bash
docker exec transit-kafka kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group transit-alert-service
```

You get a row per partition: `CURRENT-OFFSET`, `LOG-END-OFFSET`, and **`LAG`** (the difference).
Lag is *the* number to watch in production — it says how far behind you are.

Now: **stop alert-service**, wait a few minutes while the processor keeps producing, and run the
command again. Watch lag climb. Start it back up and watch lag drain to zero. Nothing was lost —
that is the log doing its job, and it is the thing a queue could not do for you.

---

## 3.3 Committing offsets, and what "at-least-once" costs you

**In one sentence:** you choose *when* to commit, and that choice decides whether failures cause
duplicates or losses.

Commit **before** processing → a crash mid-processing means the record is skipped. Lost.
Commit **after** processing → a crash means it is redelivered. Duplicated.

You cannot have neither, because the commit and the processing are two separate actions and a
machine can die between them. So real systems pick **at-least-once** (duplicates possible) and then
make processing **idempotent** — safe to run twice.

**In this project:** auto-commit is off and the ack mode is `RECORD`
([`KafkaConsumerConfig.java:66`](alert-service/src/main/java/in/transitpulse/alert/config/KafkaConsumerConfig.java:65)),
so offsets advance only after a record is genuinely handled. Redelivery is then made harmless by a
unique constraint on `alert_id` in the database, where `alert_id` is derived deterministically from
route + window + severity — so a redelivered alert computes the same id and the insert is a no-op.

**Look at** →
[`DelayAlertListener.java`](alert-service/src/main/java/in/transitpulse/alert/application/DelayAlertListener.java)
and [`V1__alert_schema.sql`](alert-service/src/main/resources/db/migration/V1__alert_schema.sql)

> This pattern — at-least-once delivery plus an idempotent write — is how the large majority of
> production Kafka consumers work. Learn it before you learn exactly-once.

---

## 3.4 Poison records, retries and dead letter topics

**The problem:** one record fails to process. The consumer retries forever. Because a partition is
strictly ordered, **every record behind it is now stuck**. One bad record halts a partition.

**The fix:** retry a few times with growing gaps, then move the record aside to a **dead letter
topic** and carry on.

**In this project:** 4 retries, starting at 1s and doubling to a 30s cap, then published to
`<topic>.dlt`.

**Look at** →
[`KafkaConsumerConfig.java:96`](alert-service/src/main/java/in/transitpulse/alert/config/KafkaConsumerConfig.java:96)

There is a subtle detail worth your time in `deadLetterTemplate()`: a failed record might be a
perfectly good `DelayAlert` that failed *during* processing, or raw bytes that never deserialised
at all. Those need different serializers, so the template delegates by type. The ingest side makes
the same call differently —
[its DLQ is plain text](ingest-service/src/main/java/in/transitpulse/ingest/config/KafkaProducerConfig.java:80),
because a payload lands there precisely *because* it did not fit the schema, so demanding a schema
to store it would be circular.

---

# Level 4 — Kafka Streams

Everything so far was the plain Kafka client. **Kafka Streams** is a library on top of it for
computing over topics — grouping, joining, windowing, aggregating. It is a library, not a cluster:
`delay-processor` is an ordinary Java process.

The whole topology is one file, and it is worth reading in full once you finish this level:

**Look at** →
[`DelayTopology.java`](delay-processor/src/main/java/in/transitpulse/processor/topology/DelayTopology.java)

## 4.1 KStream vs KTable

The one distinction the rest of Streams is built on:

|  | **KStream** | **KTable** |
|---|---|---|
| A record means | an **event** that happened | the **current state** of a key |
| Two records, same key | two independent facts | the second **replaces** the first |
| Real-world analogue | "£50 was deposited" | "the balance is £320" |
| In this project | `stop-arrivals` — a bus arrived | `route-metadata` — route 32739 is named "29C" |

**Look at** →
[`DelayTopology.java:92`](delay-processor/src/main/java/in/transitpulse/processor/topology/DelayTopology.java:92)
(`builder.table(...)`) versus
[`:98`](delay-processor/src/main/java/in/transitpulse/processor/topology/DelayTopology.java:98)
(`.stream(...)`). Same broker, same kind of topic — different interpretation.

---

## 4.2 Log compaction — a topic that behaves like a table

For a KTable to be rebuildable, the topic behind it must keep **at least the newest record for
every key, forever**. Normal retention would delete a route's name after 7 days and the table
would develop holes.

**Compaction** is the other cleanup policy: instead of deleting by age, Kafka keeps the latest
record per key and garbage-collects older versions of that same key.

**In this project:** `route-metadata` is the compacted topic.

**Look at** →
[`KafkaTopicsConfig.java:56`](ingest-service/src/main/java/in/transitpulse/ingest/config/KafkaTopicsConfig.java:56)

**Try it:**

```bash
docker exec transit-kafka kafka-topics --bootstrap-server kafka:29092 --describe --topic transit.route-metadata.v1
```

Look for `cleanup.policy=compact` and compare with `transit.stop-arrivals.v1`, which uses
`delete`.

---

## 4.3 Event time vs processing time

**In one sentence:** the time a thing *happened* is not the time you *heard about it*, and
windowing on the wrong one silently produces wrong numbers.

This project is an unusually clear illustration, because three timestamps travel with every
arrival:

| Timestamp | Meaning |
|---|---|
| `arrivedAt` | when the bus actually reached the stop — **the event time** |
| `observedAt` | when the feed told us, which can be hours later |
| broker timestamp | when we wrote the record — depends on our poll schedule |

MTC's feed keeps re-serving trips that finished hours ago. A bus that reached a stop at 20:17 is
still in responses at 23:57. Window on observation time and you report a three-hour-old delay as
the route's *current* state. Window on broker time and a replay collapses an entire day into one
window.

So the topology tells Streams to use `arrivedAt`, via a **timestamp extractor**:

**Look at** →
[`ArrivalTimeExtractor.java`](delay-processor/src/main/java/in/transitpulse/processor/topology/ArrivalTimeExtractor.java)

Because of it, stale re-reports land in windows that already closed and are harmlessly ignored.

**The related idea:** since events arrive late, a window cannot close the instant its end time
passes — it waits a **grace period**. Here that is 3 minutes
([`application.yml`](delay-processor/src/main/resources/application.yml)). Grace is the explicit
trade between waiting for stragglers and giving an answer.

---

## 4.4 Rekeying and repartitioning

Recall [1.4](#14-keys-and-why-they-decide-ordering): arrivals are keyed by **vehicle**, but delay
must be aggregated per **route**.

Changing a key is `selectKey(...)` and looks free. It is not. Records for a given route are
currently scattered across all six partitions, so before Streams can aggregate per route it must
physically **rewrite every record into a hidden internal topic**, keyed the new way. That is a
**repartition**, and it means a full extra round-trip through the broker.

**Look at** →
[`DelayTopology.java:105-109`](delay-processor/src/main/java/in/transitpulse/processor/topology/DelayTopology.java:105)
— and read the comment, which says the repartition is deliberate.

**Try it** — see the hidden topic Streams created for it:

```bash
docker exec transit-kafka kafka-topics --bootstrap-server kafka:29092 --list | grep transit-delay-processor
```

Those `-repartition` and `-changelog` topics are managed by Streams. You did not create them and
you should not write to them, but knowing they exist explains a lot of disk usage.

---

## 4.5 Windows and aggregation

**In one sentence:** an infinite stream has no "total", so you compute over bounded slices of
time.

**In this project:** 15-minute tumbling windows (fixed, non-overlapping), 3 minutes of grace.

**Look at** →
[`DelayTopology.java:110-116`](delay-processor/src/main/java/in/transitpulse/processor/topology/DelayTopology.java:110)

The aggregation keeps a running sum, a count, a max and the set of vehicles seen — enough to
compute an average later without storing every record. The result is keyed by
`Windowed<String>`: **route + which window**, not just route. A route has one result *per window*.

---

## 4.6 Suppression — waiting for a final answer

Here is a genuinely counter-intuitive thing about streaming aggregations: **they emit continuously
as data arrives**. A 15-minute window does not produce one result at the end — it produces an
updated result every time it changes. The number moves.

For a dashboard that is exactly right. For an alert it is a disaster: you would push five
notifications as the average crept upward, and **you cannot un-send a notification**.

`suppress(untilWindowCloses(...))` holds results back and emits **once**, when the window is final.

**Look at** →
[`DelayTopology.java:151`](delay-processor/src/main/java/in/transitpulse/processor/topology/DelayTopology.java:151)

The elegant part: both behaviours come from **one** aggregation, split into two branches — live
updates to `route-delays`, suppressed finals to `delay-alerts`. The numbers are computed once.

**Try it** — watch the difference with your own eyes. Run these in two terminals while the system
is live:

```bash
docker exec transit-schema-registry kafka-avro-console-consumer --bootstrap-server kafka:29092 --property schema.registry.url=http://schema-registry:8081 --topic transit.route-delays.v1
```

```bash
docker exec transit-schema-registry kafka-avro-console-consumer --bootstrap-server kafka:29092 --property schema.registry.url=http://schema-registry:8081 --topic transit.delay-alerts.v1
```

The first chatters. The second is silent, then occasionally emits one settled statement. That
contrast *is* the lesson.

---

## 4.7 State stores and changelogs

Aggregation needs memory — a running total has to live somewhere. Streams keeps that in a local
embedded database (RocksDB) called a **state store**.

Local storage on a machine that can die would normally be a liability. Streams solves it by
writing every change to a **changelog topic** in Kafka. Lose the machine, and a new instance
rebuilds its store by replaying the changelog. Durable local state, backed by the log.

**In this project** there is a hand-written store, which is the clearest way to see the mechanism:

**Look at** →
[`ArrivalDeduplicator.java`](delay-processor/src/main/java/in/transitpulse/processor/topology/ArrivalDeduplicator.java)

Two things to take from it:

1. **Why deduplicate twice?** ingest-service already filters duplicates in memory. But that filter
   is per-instance and evaporates on restart — and replaying the topic from the beginning, *which
   is the entire point of keeping a log*, would then double-count every arrival. Cheap filtering at
   the edge, authoritative filtering in the core.
2. **A store that only grows is a slow-motion outage.** Old entries are purged by a **punctuator**
   — a scheduled callback. Note it fires on `STREAM_TIME`, not wall-clock: during a replay the
   sweep must follow the data, or a backfill of yesterday would purge entries it still needs.

---

## 4.8 Exactly-once

Now that [3.3](#33-committing-offsets-and-what-at-least-once-costs-you) has made the problem
concrete: `processing.guarantee=exactly_once_v2` makes the offset commit and the output writes into
**one atomic Kafka transaction**. Either all of it lands or none does. A crash mid-window cannot
double-count arrivals or emit an alert twice.

**Look at** →
[`application.yml`](delay-processor/src/main/resources/application.yml) — `processing.guarantee`

**The catch, and it is the important part:** this only works *inside* Kafka. The moment you write
to Postgres, call an API, or notify a human, you are outside the transaction and exactly-once
cannot follow you there.

Which is why the downstream consumer does **not** try. `alert-service` accepts at-least-once and
relies on its unique constraint instead. But it does set one thing:

```
isolation.level = read_committed
```

([`KafkaConsumerConfig.java:65`](alert-service/src/main/java/in/transitpulse/alert/config/KafkaConsumerConfig.java:64))

Without it, the consumer would read records belonging to transactions that later **aborted** — and
alert commuters about delays that were rolled back. If you take one thing from this lesson: a
transactional producer is only half the setup, and the consumer half is easy to forget.

---

## 4.9 Interactive queries

The aggregation's state already lives in a local store. **Interactive queries** let you read it
directly over HTTP, instead of consuming the output topic into a separate database first.

**Look at** →
[`DelayQueryController.java`](delay-processor/src/main/java/in/transitpulse/processor/web/DelayQueryController.java)

**Try it** (needs delay-processor running, during Chennai daytime for real data):

```bash
curl http://localhost:8092/api/delays/routes/32739
```

The wrinkle when you scale out: with several instances, the key you want may live on a *different*
instance. Streams tells you which one via `application.server`, and you forward the request. That
config is set in [`application.yml`](delay-processor/src/main/resources/application.yml).

---

# Level 5 — The ecosystem

## 5.1 Kafka Connect

**In one sentence:** Connect moves data between Kafka and other systems using configuration
instead of code.

A **source** connector pulls data in; a **sink** connector pushes it out. You write JSON, not a
consumer.

**In this project:** a JDBC sink copies `route-delays` into the Postgres table
`route_delay_history`.

**Look at** → [`route-delay-sink.json`](docker/connect/route-delay-sink.json)

Worth noticing in that file: it uses `AvroConverter` with the Schema Registry (so it understands
[2.5](#25-schemas--avro-and-the-schema-registry)), it renames camelCase fields to snake_case with a
**transform**, and it has its own dead letter queue — the same idea as
[3.4](#34-poison-records-retries-and-dead-letter-topics), configured rather than coded.

**Try it:**

```bash
curl http://localhost:8083/connectors/route-delay-sink/status
```

```bash
docker exec transit-postgres psql -U transit -d transitpulse -c "select route_no, avg_delay_seconds, window_start from route_delay_history order by window_start desc limit 5;"
```

> Ask yourself: why does this project use Connect for history, but a hand-written consumer for
> alerts? Because the history path is a plain copy with no logic, and the alert path needs
> subscription matching and deduplication. Connect is for the boring half.

---

## Concept → file index

| Concept | File |
|---|---|
| Topics, partitions, retention, compaction | [`KafkaTopicsConfig.java`](ingest-service/src/main/java/in/transitpulse/ingest/config/KafkaTopicsConfig.java) |
| Key design and ordering | [`Topics.java`](transit-common/src/main/java/in/transitpulse/common/Topics.java) |
| acks, idempotence, batching, compression | [`KafkaProducerConfig.java`](ingest-service/src/main/java/in/transitpulse/ingest/config/KafkaProducerConfig.java) |
| Avro schemas and evolution | [`transit-common/src/main/avro`](transit-common/src/main/avro) |
| Consumer groups, offsets, retries, DLQ, `read_committed` | [`KafkaConsumerConfig.java`](alert-service/src/main/java/in/transitpulse/alert/config/KafkaConsumerConfig.java) |
| Idempotent consumption | [`DelayAlertListener.java`](alert-service/src/main/java/in/transitpulse/alert/application/DelayAlertListener.java) |
| KStream, KTable, rekeying, windows, suppression, joins | [`DelayTopology.java`](delay-processor/src/main/java/in/transitpulse/processor/topology/DelayTopology.java) |
| Processor API, state store, punctuator | [`ArrivalDeduplicator.java`](delay-processor/src/main/java/in/transitpulse/processor/topology/ArrivalDeduplicator.java) |
| Event time | [`ArrivalTimeExtractor.java`](delay-processor/src/main/java/in/transitpulse/processor/topology/ArrivalTimeExtractor.java) |
| Exactly-once, Streams tuning | [`delay-processor/application.yml`](delay-processor/src/main/resources/application.yml) |
| Interactive queries | [`DelayQueryController.java`](delay-processor/src/main/java/in/transitpulse/processor/web/DelayQueryController.java) |
| Kafka Connect sink | [`route-delay-sink.json`](docker/connect/route-delay-sink.json) |
| Testing a topology | [`DelayTopologyTest.java`](delay-processor/src/test/java/in/transitpulse/processor/topology/DelayTopologyTest.java) |

---

## Where to go next

**Read the topology test.** Once Level 4 makes sense,
[`DelayTopologyTest.java`](delay-processor/src/test/java/in/transitpulse/processor/topology/DelayTopologyTest.java)
is the highest-value file here. `TopologyTestDriver` runs the real topology with **no broker and no
Docker**, and lets you set event time by hand — so you can push a late arrival and assert what
happens. It runs in seconds:

```bash
mvn -pl delay-processor test
```

Change a number in the topology, watch a test fail, understand why. That loop teaches windowing
faster than any amount of reading.

**Then try these, roughly in order of difficulty:**

1. Change the window from 15 minutes to 5 in
   [`application.yml`](delay-processor/src/main/resources/application.yml). Which tests fail, and
   why?
2. Drop `suppress` from the alert branch. Watch `delay-alerts` start chattering.
3. Run a second `alert-service` on a different port and watch the rebalance in
   `kafka-consumer-groups --describe`.
4. Add a field to an `.avsc` **without** a default, rebuild, and watch a consumer break. Then add
   the default and watch it work. That is schema evolution taught the memorable way.
5. Reset the consumer group and replay the whole topic from the beginning:
   ```bash
   docker exec transit-kafka kafka-consumer-groups --bootstrap-server kafka:29092 --group transit-alert-service --reset-offsets --to-earliest --all-topics --execute
   ```
   (Stop alert-service first — Kafka refuses to reset offsets for an active group.)

**Official docs**, once the concepts have names you recognise:
[Kafka design](https://kafka.apache.org/documentation/#design) ·
[Kafka Streams concepts](https://kafka.apache.org/documentation/streams/core-concepts) ·
[Confluent Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html)

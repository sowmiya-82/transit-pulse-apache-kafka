# Transit Pulse

**Is my bus running late today? Transit Pulse answers that question for Chennai, in real time.**

It watches the city's live bus feed, works out how late each route is running right now, and warns
you when a route is late enough that you should change your plans.

Built with [Apache Kafka](https://kafka.apache.org). If you have never used Kafka, that is fine —
this page explains everything as it goes, and [LEARN.md](LEARN.md) teaches it properly afterwards.

---

![Transit Pulse dashboard](docs/screenshots/02-dashboard.png)

> Live Chennai bus delays, computed through Apache Kafka.
> More views in [`docs/screenshots`](docs/screenshots) — including a
> [live Kafka partition diagram](docs/screenshots/04-kafka-pipeline.png) that shows records
> landing in the partition their key actually hashes to.

## Contents

1. [What problem does this solve?](#1-what-problem-does-this-solve)
2. [How it works, in five steps](#2-how-it-works-in-five-steps)
3. [Words you will need](#3-words-you-will-need)
4. [What is inside the project](#4-what-is-inside-the-project)
5. [Run it yourself](#5-run-it-yourself)
6. [Things to look at once it is running](#6-things-to-look-at-once-it-is-running)
7. [How it works, in detail](#7-how-it-works-in-detail)
8. [What this project shows about Kafka](#8-what-this-project-shows-about-kafka)
9. [Questions you might have](#9-questions-you-might-have)
10. [Where the data comes from](#10-where-the-data-comes-from)
11. [Testing](#11-testing)
12. [Troubleshooting](#12-troubleshooting)
13. [Learn Kafka from this project](#13-learn-kafka-from-this-project)

---

## 1. What problem does this solve?

Chennai's public bus network (MTC) runs about **3,400 buses**. The official app shows you where a
bus is *right now*, on a map.

That sounds useful, and it is — but it does not answer the question a commuter actually has:

> *"Is route 29C running late today? Should I leave now, or in fifteen minutes?"*

A dot on a map cannot tell you that. You would have to watch it for twenty minutes and guess.

**Transit Pulse works it out for you.** It checks the buses every 30 seconds, compares when each
bus *actually* reached a stop against when it was *supposed to*, and averages that across the whole
route. If a route is running badly late, it tells you.

This is not a toy example with invented data. It reads Chennai's real bus feed. While this project
was being built, **route 29C was measured running 85 minutes behind schedule.**

---

## 2. How it works, in five steps

Here is the whole system. Five steps, no jargon:

```text
  ① A bus moves around Chennai.
     MTC's servers know roughly where it is.
                    │
                    ▼
  ② Our "ingest-service" asks MTC every 30 seconds:
     "where are the buses on the routes I care about?"
                    │
                    │   It saves one small record per bus arrival, like:
                    │   "bus 4821 reached Adyar Depot at 15:04, 12 minutes late"
                    ▼
  ③ Kafka stores those records, and keeps them for 7 days.
     Think of it as a notebook that you only ever add lines to.
                    │
                    ▼
  ④ Our "delay-processor" does the maths.
     It reads the records and works out, for each route:
     "between 15:00 and 15:15, route 29C averaged 26 minutes late"
                    │
                    ▼
  ⑤ Our "alert-service" tells a commuter.
     A live web page updates, and anyone subscribed to 29C gets an alert.
```

**A fair question: why is Kafka in the middle at all?** Step ② could just call step ④ directly and
skip it. Three reasons it does not:

- **Nothing gets lost.** If the maths service crashes for an hour, the records are still sitting in
  Kafka waiting. When it restarts, it catches up. Nothing is dropped.
- **You can redo the past.** Found a bug in the delay calculation? Fix it and re-run it over last
  week's records. You do not need to ask MTC for that data again — you already kept it.
- **You can add things without breaking things.** Later we added a second reader that copies
  everything into a database for history. The service writing the data never even knew.

---

## 3. Words you will need

Only eight. Everything else on this page is plain English.

| Word | What it means here |
|---|---|
| **Kafka** | A system that stores streams of records and lets many programs read them independently |
| **Record** | One small piece of data. Here: "bus 4821 arrived at this stop, 12 minutes late" |
| **Topic** | A named list of records. Like a table, but you only ever add to the end. We have six |
| **Producer** | A program that adds records to a topic |
| **Consumer** | A program that reads records from a topic |
| **Partition** | Each topic is split into 6 pieces so 6 programs can read it at once — that is how it scales |
| **Avro** | The compact format the records are written in, so every program agrees on their shape |
| **Kafka Streams** | A Java library for doing maths over a topic — grouping, averaging, and so on |

That is enough to read the rest of this page. [LEARN.md](LEARN.md) goes properly into each one.

---

## 4. What is inside the project

Four folders. Three of them are programs that run; one is shared code.

| Folder | Is it a running program? | What it does |
|---|---|---|
| [`transit-common`](transit-common) | No — shared code | Defines the shape of the data, and the names of the six topics. Used by the other three |
| [`ingest-service`](ingest-service) | Yes, on port **8091** | Asks MTC for bus data and writes it into Kafka |
| [`delay-processor`](delay-processor) | Yes, on port **8092** | Reads that data and calculates how late each route is |
| [`alert-service`](alert-service) | Yes, on port **8090** | Sends alerts and serves the web dashboard |

And one more folder, [`docker`](docker), which holds the setup for everything the project needs but
did not write: Kafka itself, a database, and some monitoring tools.

---

## 5. Run it yourself

### What you need first

| | |
|---|---|
| **Java 21** | check with `java -version` |
| **Maven 3.9+** | check with `mvn -version` |
| **Docker Desktop** | must be **running**, not just installed |

### The easy way (one command)

This starts everything: Kafka, the database, and all three services.

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.apps.yml up -d --build
```

**Be patient the first time.** It downloads several large images and compiles the Java code inside
the container. Five to ten minutes is normal. It is much faster after that.

Check whether everything came up:

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.apps.yml ps
```

You want every row to say `running` or `healthy`. If one says `restarting`, jump to
[Troubleshooting](#12-troubleshooting).

Then open **http://localhost:8090** in a browser. That is the dashboard.

### The developer way (for changing the code)

Run the supporting infrastructure in Docker, but the three Java services yourself, so you can
restart them quickly.

**Step 1** — start Kafka, the database and the monitoring tools:

```bash
docker compose -f docker/docker-compose.yml up -d
```

**Step 2** — compile everything:

```bash
mvn clean install
```

**Step 3** — start the three services, each in its own terminal window.

Start this one **first**, and wait for it to finish starting. It creates the six topics that the
other two need. (After the very first run the topics already exist, so the order stops mattering.)

```bash
mvn -pl ingest-service spring-boot:run
```

Then these two, in any order:

```bash
mvn -pl delay-processor spring-boot:run
```

```bash
mvn -pl alert-service spring-boot:run
```

### One last optional step

This tells Kafka to also copy every delay measurement into the PostgreSQL database, so you keep a
history rather than just the live picture:

```bash
curl -X POST -H "Content-Type: application/json" --data @docker/connect/route-delay-sink.json http://localhost:8083/connectors
```

### Stopping everything

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.apps.yml down -v
```

### ⏰ Important: pick the right time of day

Chennai's buses run from roughly **05:00 to 23:00 India time (IST)**. Outside those hours there are
no buses moving, so the feed is empty and the dashboard will correctly show nothing.

**If your dashboard is empty, check the clock in Chennai before assuming something is broken.**

---

## 6. Things to look at once it is running

Start with the first two. The rest are there when you are curious.

| What you will see | Open this |
|---|---|
| 🚌 **The dashboard** — live alerts, plus delay trends over time | http://localhost:8090 |
| 🔍 **Kafka's own control panel** — browse the actual records | http://localhost:8080 |
| How late one route is right now | http://localhost:8092/api/delays/routes/32739 |
| Every route with recent data | http://localhost:8092/api/delays/active |
| The most recent alerts, as raw data | http://localhost:8090/api/alerts/recent |
| Delay history for a route, as raw data | http://localhost:8090/api/history/series?routes=29C&hours=6 |
| Routes that have history to chart | http://localhost:8090/api/history/routes |
| Which routes are being watched | http://localhost:8091/api/ingest/watched-routes |
| Charts and metrics | http://localhost:3000 (Grafana) |

> **Tip:** http://localhost:8080 is the most interesting one for learning. You can click into any
> topic and read the actual records flowing through it.

Route `32739` is 29C going from Perambur to Besant Nagar. `32740` is the same route coming back.

You can also add a route to watch while it is running:

```bash
curl -X POST http://localhost:8091/api/ingest/routes/32740/poll
```

---

## 7. How it works, in detail

This is the same five steps as [section 2](#2-how-it-works-in-five-steps), with everything filled
in. Do not worry if parts of it are unfamiliar — [LEARN.md](LEARN.md) explains each piece.

```text
                               MTC ITS API
                 ~3,400 buses  ·  undocumented JSON feed
                                    │
                                    ▼

───  ①  INGEST · ingest-service · :8091  ─────────────────────────────────────

                           Poll watched routes
                  2 req/s  ·  retried  ·  circuit broken
                                    │
                                    ▼
                                Normalise
              JSON → Avro  ·  rebuild the true arrival time
                                    │
                                    ▼
                               Drop repeats
                        in-memory  ·  per instance
                                    │
          ┌─────────────────────────┬───────────────────────────┐
          ▼                         ▼                           ▼

───  ②  TRANSPORT · Apache Kafka · :9092  ────────────────────────────────────

  vehicle-positions           stop-arrivals               route-metadata
    key: vehicleId            key: vehicleId               key: routeId
     replay only                                          log-compacted
                                    │                           ┆
                                    ▼                           ┆

───  ③  PROCESS · delay-processor · Kafka Streams · :8092  ───────────────────

                      Drop repeats, authoritatively             ┆
              state store + changelog  ·  survives restarts     ┆
                                    │                           ┆
                                    ▼                           ┆
                        Rekey  vehicleId → routeId              ┆
                          deliberate repartition                ┆
                                    │                           ┆
                                    ▼                           ┆
                        Aggregate delay per route               ┆
                 15-min windows on EVENT TIME (arrivedAt)       ┆
                                    │                           ┆
                       one aggregation, two readers             ┆
                    ┌───────────────┴───────────────┐           ┆
               every update                only at window close ┆
                    ▼                               ▼           ┆
               (continuous)                 suppress → settle   ┆
                    │                      ≥3 samples, ≥10 min  ┆
                    │                               │           ┆
                    ▼                               ▼           ┆
           Enrich: + route name            Enrich: + route name ┆
                    ▲                               ▲           ┆
                    └┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┴┄┄┄┄┄┄┄┄┄┄┄┘
                     left join against the route-metadata KTable

                    │                               │
                    ▼                               ▼

───  ④  SERVE · output topics  ───────────────────────────────────────────────

               route-delays                    delay-alerts
            windowed snapshots         one settled alert per window
                    │                               │
                    ▼                               ▼

───  ⑤  CONSUME  ─────────────────────────────────────────────────────────────

              Kafka Connect              alert-service  ·  :8090
                JDBC sink              match commuter subscriptions
                    │                               │
                    │                   ┌───────────┴───────────┐
                    ▼                   ▼                       ▼
                PostgreSQL          Dashboard               PostgreSQL
           route_delay_history    live, over SSE          alert_history


          Interactive queries read live window state straight from the
             Streams store:  GET :8092/api/delays/routes/{routeId}
```

<details>
<summary>Same diagram as Mermaid, for viewers that render it</summary>

```mermaid
flowchart TB
    MTC[/"<b>MTC ITS API</b><br/>~3,400 buses · undocumented feed"/]

    subgraph S1["① INGEST · ingest-service"]
        direction TB
        POLL["<b>Poll watched routes</b><br/>rate limited · retried · circuit broken"]
        NORM["<b>Normalise</b><br/>JSON → Avro · reconstruct true arrival time"]
        DED1["<b>Drop repeats</b><br/>same bus re-served under every stop"]
        POLL --> NORM --> DED1
    end

    subgraph S2["② TRANSPORT · Apache Kafka"]
        direction TB
        T2["<b>stop-arrivals</b><br/>key: vehicleId"]
        T3["<b>route-metadata</b><br/>compacted · key: routeId"]
    end

    subgraph S3["③ PROCESS · delay-processor · Kafka Streams"]
        direction TB
        WIN["<b>Aggregate delay per route</b><br/>15-min windows on event time"]
        SPLIT{"<b>Two readers,<br/>two needs</b>"}
    end

    subgraph S4["④ SERVE"]
        direction TB
        T4["<b>route-delays</b><br/>continuous"]
        T5["<b>delay-alerts</b><br/>settled, once per window"]
    end

    subgraph S5["⑤ CONSUME · alert-service"]
        direction TB
        NOTIFY["<b>Commuter alert</b><br/>29C is 26 min late — leave later"]
        DASH["<b>Live dashboard</b><br/>updates as the figures move"]
    end

    PG[("<b>PostgreSQL</b><br/>delay history + alert log")]

    MTC ==> POLL
    DED1 ==> T2
    POLL -. catalogue .-> T3
    T2 ==> WIN
    T3 -. enriches .-> WIN
    WIN ==> SPLIT
    SPLIT ==>|"every update"| T4
    SPLIT ==>|"only when window closes"| T5
    T4 -. Kafka Connect .-> PG
    T5 ==> NOTIFY
    NOTIFY --> DASH
    NOTIFY --> PG

    classDef source fill:#FFF4E5,stroke:#D98324,stroke-width:2px,color:#3D2B00
    classDef service fill:#E8F0FE,stroke:#3B6FD4,stroke-width:2px,color:#0B2545
    classDef topic fill:#E9F7EF,stroke:#2F8F5B,stroke-width:2px,color:#04331C
    classDef store fill:#F3EAFB,stroke:#7C4DDA,stroke-width:2px,color:#2E1065
    classDef human fill:#FFF0F3,stroke:#D33F45,stroke-width:2px,color:#4C0519

    class MTC source
    class POLL,NORM,DED1,WIN,SPLIT service
    class T2,T3,T4,T5 topic
    class PG store
    class DASH,NOTIFY human
```

</details>

### The six topics

A topic is just a named list of records. Here is what each one holds, who writes it, and who reads
it.

| Topic | What it holds | Written by | Read by |
|---|---|---|---|
| `transit.vehicle-positions.v1` | Raw GPS positions | ingest | nobody yet — kept for replay |
| `transit.stop-arrivals.v1` | "This bus reached this stop, this late" | ingest | delay-processor |
| `transit.route-metadata.v1` | Route names, so "32739" can be shown as "29C" | ingest | delay-processor |
| `transit.route-delays.v1` | "Route 29C averaged 26 min late, 15:00–15:15" | delay-processor | the database copier |
| `transit.delay-alerts.v1` | Only the delays bad enough to tell someone about | delay-processor | alert-service |
| `transit.ingest.dlq.v1` | Records that could not be understood, kept for inspection | ingest | a human |

The `.v1` on the end is deliberate. If the shape of the data ever has to change in a way that would
break existing readers, we create a `.v2` topic instead of silently breaking them.

### When does it actually alert you?

Not every late bus is worth a notification. The rules:

| How late the route is, on average | What happens |
|---|---|
| under 5 minutes | Counted as on time. Nothing happens |
| 5 to 10 minutes | Recorded, but no alert. This is normal Chennai traffic |
| 10 to 20 minutes | **Alert** — "moderate" |
| over 20 minutes | **Alert** — "severe" |

Plus one extra rule: at least **3 different bus arrivals** must have been seen in that 15-minute
window. One unlucky bus stuck behind a lorry is not a pattern, and a service that cries wolf gets
muted and then ignored.

---

## 8. What this project shows about Kafka

If you are here to learn Kafka, or to judge whether this project is any good, this is the section
that matters. Each row is a real Kafka concept and the file where you can see it used.

| Kafka concept | In plain words | Where to look |
|---|---|---|
| Producers, `acks`, idempotence | Writing data without losing it or duplicating it | [`KafkaProducerConfig`](ingest-service/src/main/java/in/transitpulse/ingest/config/KafkaProducerConfig.java) |
| Keys and partitioning | Choosing what stays in order, and what can scale | [`Topics`](transit-common/src/main/java/in/transitpulse/common/Topics.java) |
| Avro and Schema Registry | Agreeing on the shape of data, and changing it safely later | [`transit-common/src/main/avro`](transit-common/src/main/avro) |
| Kafka Streams | Windowing, averaging, joining two streams together | [`DelayTopology`](delay-processor/src/main/java/in/transitpulse/processor/topology/DelayTopology.java) |
| State stores | Remembering things between records, without losing them on restart | [`ArrivalDeduplicator`](delay-processor/src/main/java/in/transitpulse/processor/topology/ArrivalDeduplicator.java) |
| Event time | Using when something *happened*, not when you heard about it | [`ArrivalTimeExtractor`](delay-processor/src/main/java/in/transitpulse/processor/topology/ArrivalTimeExtractor.java) |
| Exactly-once processing | Making sure a crash cannot double-count anything | [`delay-processor/application.yml`](delay-processor/src/main/resources/application.yml) |
| Consumer groups, retries, dead letters | Reading reliably, and handling data you cannot process | [`KafkaConsumerConfig`](alert-service/src/main/java/in/transitpulse/alert/config/KafkaConsumerConfig.java) |
| Idempotent consumers | Safely handling the same message twice | [`DelayAlertListener`](alert-service/src/main/java/in/transitpulse/alert/application/DelayAlertListener.java) |
| Interactive queries | Reading live results straight out of memory, with no database | [`DelayQueryController`](delay-processor/src/main/java/in/transitpulse/processor/web/DelayQueryController.java) |
| Log compaction | A topic that behaves like a lookup table | [`KafkaTopicsConfig`](ingest-service/src/main/java/in/transitpulse/ingest/config/KafkaTopicsConfig.java) |
| Kafka Connect | Copying data to a database using config instead of code | [`route-delay-sink.json`](docker/connect/route-delay-sink.json) |
| Testing a topology | Testing all of the above with no Kafka running at all | [`DelayTopologyTest`](delay-processor/src/test/java/in/transitpulse/processor/topology/DelayTopologyTest.java) |

---

## 9. Questions you might have

These are the design decisions in the project, written as the questions people actually ask.

<details>
<summary><b>Why store the data under the bus, when you care about the route?</b></summary>

<br>

Each arrival record is filed under the **bus** (`vehicleId`), not the route. That looks backwards,
since the whole point is measuring routes.

The reason is ordering. Kafka only guarantees order *within a partition*, and records with the same
key always land in the same partition. Filing by bus means every report about one bus arrives in
order, which is what the duplicate-detection needs to work.

Delay, though, belongs to a route. So later the processor re-files the records by route. That is a
real cost — it rewrites every record — and the code says so out loud rather than hiding it.

**The general lesson:** picking a key means picking what stays in order. It is the first decision
you make and the hardest to undo.

</details>

<details>
<summary><b>Why check for duplicates twice?</b></summary>

<br>

MTC's feed repeats itself a lot. The same bus appears under all 41 stops on its route, and the same
position is sent again on every poll until the bus's GPS reports something new.

So duplicates are removed twice:

1. **In ingest-service**, in memory. Cheap and fast, and cuts the volume by roughly 100×. But it is
   forgotten when the service restarts.
2. **In delay-processor**, backed by Kafka itself. Slower, but it survives restarts.

Why bother with the second one? Because replaying old data is the entire point of keeping it. If
you re-ran last week's records through a filter that had forgotten everything, you would count
every arrival twice and report double the real delay.

</details>

<details>
<summary><b>Why are there two output topics instead of one?</b></summary>

<br>

Because the dashboard and the alerts want opposite things.

The **dashboard** wants constant updates. A number that ticks up and down as buses report in is
exactly right — it feels alive.

**Alerts** want the opposite. You want one final, settled statement per 15-minute window, because
**you cannot un-send a notification**. Five alerts as the average crept upward would be five
reasons to mute the app.

So one calculation feeds two outputs: `route-delays` updates constantly, and `delay-alerts` waits
until the window is finished and then speaks once. The maths is only done once.

</details>

<details>
<summary><b>Why use the bus's arrival time instead of the current time?</b></summary>

<br>

This one caused real bugs, and it is the most valuable idea in the project.

Every arrival carries three different timestamps:

| Timestamp | Meaning |
|---|---|
| `arrivedAt` | when the bus actually reached the stop |
| `observedAt` | when MTC's feed told us — sometimes hours later |
| the storage time | when we happened to write it down |

MTC keeps re-sending trips that finished hours ago. A bus that reached a stop at 20:17 is still
showing up in responses at 23:57.

If you group by *when you heard about it*, you would report a three-hour-old delay as the route's
current state. If you group by *when you wrote it down*, replaying a day of history would squash
the entire day into one 15-minute window.

So the project groups by `arrivedAt`, the time it really happened. Old repeats then land in windows
that are already closed, and are harmlessly ignored.

There is a sting in the tail: MTC gives the arrival time as just `"20:17"`, with no date. Working
out which day that was needs one rule that always holds — a bus cannot arrive *after* you were told
it already had.

</details>

<details>
<summary><b>Why only watch a few routes instead of all 31,000?</b></summary>

<br>

MTC has about 31,000 route directions, and its catalogue does not say which ones currently have
buses on them. That information is simply not published anywhere.

Could we check them all to find out? At a polite 2 requests per second, one full sweep takes **over
four hours** — by which time the answer is out of date and you would start again.

So the project watches a deliberately chosen list of busy real routes, and you can add more while
it is running. The full catalogue is still downloaded, but for a different reason: to know that
route 32739 should be displayed as "29C".

</details>

<details>
<summary><b>Why not alert as soon as one bus is late?</b></summary>

<br>

Because one late bus is an anecdote, not a pattern. It might be a single driver stuck behind a
breakdown while the rest of the route runs fine.

An alert needs at least 3 separate arrivals in the window, and an average delay above 10 minutes.
A service that warns you about everything gets muted, and a muted service helps nobody.

</details>

---

## 10. Where the data comes from

Chennai does not publish an official real-time transit feed. This project reads the same
undocumented, public JSON API that MTC's own website uses. No login, no API key.

It is public data about a public service, and the project tries to behave decently with it:

- **It asks slowly** — a maximum of 2 requests per second, and only for a small set of routes,
  rather than hammering all 31,000.
- **It says who it is** in the `User-Agent` header rather than pretending to be a browser.
- **It throws away the on-board device id** that MTC's data includes. It is of no use for measuring
  delays, and keeping identifiers you do not need is how privacy problems start.
- **It is easy to replace.** All the MTC-specific code sits behind one interface. Swapping in a
  proper open feed later means changing one file, not rewriting the project.

<details>
<summary><b>Two genuinely strange things about this API, found the hard way</b></summary>

<br>

**1. The same URL returns two different formats depending on a header you send.**

Ask for `Accept: application/json`, politely and correctly, and it returns the data *double
encoded* — a JSON string that contains 6.4 MB of escaped JSON inside it. Leave the header off, as
MTC's own website does, and you get normal JSON.

The code now leaves the header off, and
[defensively unwraps one layer](ingest-service/src/main/java/in/transitpulse/ingest/adapter/feed/mtc/LenientJsonReader.java)
in case the strange version ever comes back.

**2. Two endpoints on the same API disagree about spelling.**

One spells its fields `Message` and `Issuccess`. The other spells the same fields `message` and
`issuccess`. They also carry different fields entirely.

So each response gets its own small class, instead of one shared "response" class that would paper
over a real difference and break confusingly later.

</details>

---

## 11. Testing

Run the fast tests. **No Docker and no Kafka needed** — these run entirely in memory, in seconds:

```bash
mvn test
```

The interesting one is
[`DelayTopologyTest`](delay-processor/src/test/java/in/transitpulse/processor/topology/DelayTopologyTest.java).
It runs the real delay calculation while letting the test control what time it is, which is the
only honest way to test something built around 15-minute windows and late-arriving data.

The slower tests start real Kafka and PostgreSQL in containers. They are skipped by default:

```bash
mvn verify -Pintegration
```

---

## 12. Troubleshooting

**The dashboard is empty.**
Check the time in Chennai first. Buses run roughly 05:00–23:00 IST; outside that there is genuinely
nothing to report. Then check that all three services are running.

**A container keeps restarting.**
Look at its logs:

```bash
docker compose -f docker/docker-compose.yml logs -f connect
```

The `connect` container is the slowest to start — it downloads a database plugin on first boot and
can take a couple of minutes. That is normal.

**`mvn spring-boot:run` fails with `Unable to establish loopback connection`.**
This is a Windows problem, and it is not caused by this project — any Java server on that machine
would fail the same way. It is usually antivirus software or a VPN interfering with how Java opens
network connections internally.

**The fix:** run everything in Docker instead, using
[the easy way](#the-easy-way-one-command). The containers use Linux internally and are not
affected.

**Something else.** [`docker/README.md`](docker/README.md) covers the infrastructure in more depth.

---

## 13. Learn Kafka from this project

If you want to actually *understand* what is happening here rather than just run it, there is a
full course built on this codebase:

### 👉 **[LEARN.md](LEARN.md)**

It starts from "what even is Kafka" and works up through 22 short lessons — topics, partitions,
keys, producers, consumers, consumer groups, schemas, windowing, exactly-once, and the rest. Every
lesson has three parts:

- **In one sentence** — the idea, in plain language
- **Look at** — the exact file in this project where it is used
- **Try it** — a command you can run to watch it actually happen

You do not need to know any Kafka to start it.

---

## Project layout

```
transit-pulse/
├── transit-common/          Shared: data shapes, topic names, time maths
├── ingest-service/          Fetches from MTC  →  writes to Kafka
├── delay-processor/         Reads from Kafka  →  calculates delays
├── alert-service/           Sends alerts, serves the dashboard
├── docker/                  Kafka, database, monitoring — everything we did not write
├── LEARN.md                 The Kafka course
└── README.md                This file
```

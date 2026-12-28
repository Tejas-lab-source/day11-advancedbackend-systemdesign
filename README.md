# Day 11/21: Kafka → Real-Time News Pipeline

News events go into a **log** that many services read at their own speed, and can read again.

This project is part of my series "21 Days of Advanced Backend & System Design".
All news in this project is **simulated**. The Kafka broker, the offsets, the rebalances and the crashes are real.

> 📸 **SCREENSHOT PLACE 1:** dashboard while everything is healthy
>
> 📸 **SCREENSHOT PLACE 2:** lag growing after one consumer was stopped
>
> 🎬 **VIDEO LINK PLACE:** _add the LinkedIn video link here_

## What it does

- A producer writes 28 fake articles per second to Kafka. The key is the category.
- **enrichment** adds tags and a simple sentiment.
- **trending** counts tags over the last 60 seconds.
- **live-feed** sends articles to the dashboard.
- **replay** is a new consumer group that reads everything again from the oldest event.

You can add, stop and crash consumers with buttons, and watch Kafka react.

## Architecture

```mermaid
flowchart LR
  P[Producer<br/>simulated news] -->|key = category| R[(raw-news<br/>3 partitions)]
  R --> E[group: enrichment<br/>3 consumers]
  E --> N[(enriched-news<br/>3 partitions)]
  N --> T[group: trending]
  T --> C[(trending<br/>1 partition)]
  N --> L[group: live-feed]
  C --> L
  R -.->|from the oldest event| X[group: replay-HHMMSS]
  L --> S[Server]
  X -.-> S
  S -->|Server-Sent Events| D[React dashboard]
```

Every consumer is its own operating system process. So "Crash" kills a real process.

## Run it

You need [Docker Desktop](https://www.docker.com/products/docker-desktop/) (Windows, macOS) or Docker Engine with the Compose plugin (Linux). You do not need Node.js.

The command is the same in PowerShell, in the macOS Terminal and in a Linux shell:

```bash
docker compose up --build
```

Then open <http://localhost:3000>. The first start downloads the images, so it takes longer.

Stop it with `Ctrl+C`. To also delete all stored events and start fresh next time:

```bash
docker compose down -v
```

Settings are optional. Copy `.env.example` to `.env` to change the port or the speed.

## Try the failure demo

**In the dashboard**

1. Wait until the enrichment lag is about 20.
2. Click **Stop** next to one enrichment consumer. Another consumer takes over its partition. It now has double work, so the lag grows.
3. After about 20 seconds, click **+ Add consumer**. Kafka gives it a partition and the lag falls again.
4. Click **+ Add consumer** once more. There are 4 consumers but only 3 partitions, so one is **idle**.
5. Click **Replay from start**. A new group reads from offset 0. The other groups do not move.
6. Click **Crash**. Kafka waits 10 seconds before it reacts. Usually a few duplicates appear, and they are caught.

**As one command** (while the app is running)

```bash
docker compose exec app node backend/scripts/demo.ts
```

It does steps 1, 2, 3 and 5, prints the numbers, and stops with an error if Kafka does not behave as described. Output of a real run:

```text
[DEMO] 2. Stopping enrichment-2
[DEMO] Rebalance finished 2.0 s after the consumer left
[DEMO] OK: lag grew from 31 to 112
[DEMO] 3. Adding a new consumer
[DEMO] enrichment-6 joined. The group caught up in 21.1 s
[DEMO] 4. Replay with a new consumer group
[DEMO] replay-205757 read 5509 articles. First offsets: {"0":0,"1":0,"2":0} (14.1 s)
```

Your numbers will be a little different. The enrichment and replay speeds are limited on purpose (`ENRICH_WORK_MS`, `REPLAY_WORK_MS`), so these numbers do **not** show how fast Kafka is.

**Check with Kafka's own tool**

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:29092 --describe --group enrichment
```

## Optional: three brokers

This needs more memory (three brokers). Stop the default setup first, because both use port 3000.

```bash
docker compose -f docker-compose.cluster.yml up --build
```

In a second terminal, stop one broker:

```bash
docker compose -f docker-compose.cluster.yml stop kafka-2
```

Look at the line "raw-news copies" at the bottom of the dashboard. The partition that was led by broker 2 gets a new leader, "in sync" changes from 3/3 to 2/3, and the news keeps flowing. Bring the broker back:

```bash
docker compose -f docker-compose.cluster.yml start kafka-2
```

## Tests

You need Node.js 26 for this (24 also works). Install once:

```bash
npm ci
```

Core logic, no Kafka needed:

```bash
npm test
```

Failure cases against a real broker:

```bash
npm run dev:kafka
```

```bash
npm run test:kafka
```

GitHub Actions runs both, and also runs the failure demo in Docker.

To work on the code, stop the `app` container, then run `npm run dev:kafka`, `npm run dev:backend` and `npm run dev:frontend` in separate terminals. The dashboard is then on <http://localhost:5173>.

## Folder structure

```text
docker-compose.yml            one broker + the app
docker-compose.cluster.yml    three brokers + the app
backend/src/
  config.ts                   all settings
  kafka.ts                    Kafka connection, creates the topics
  news.ts, producer.ts        makes fake articles and writes them
  consumer.ts                 the heart: read → process → commit
  offsetTracker.ts            which offsets may be committed
  services/                   enrichment, trending, live feed, replay
  worker.ts                   entry point of one consumer process
  consumerManager.ts          starts, stops and crashes consumer processes
  monitor.ts, lag.ts          reads offsets from Kafka, calculates lag
  dashboard.ts, server.ts     state for the UI, HTTP API
  types.ts                    data shapes shared with the frontend
backend/scripts/demo.ts       the failure demo as one command
backend/test/                 unit tests and real Kafka tests
frontend/src/                 React dashboard
docs/                         concept, speech, demo plan, LinkedIn post
```

## Why this Kafka library

I use [`@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript), pinned to 1.11.1.

- It is maintained by Confluent, the company started by the creators of Kafka. Version 1.11.1 is from December 2026.
- It is built on `librdkafka`, a C library that is used in many languages.
- The older favourite, `kafkajs`, had its last stable release (2.2.4) in February 2023.

The price: it contains native code, so it must be installed again (`npm ci`) when you change the Node.js version.

I also found a problem in 1.11.1. `admin.describeGroups()` and `admin.fetchOffsets()` crash the whole Node.js process when the group coordinator is not ready, for example on a brand-new broker. `monitor.ts` reads the offsets with `consumer.committed()` instead, and each consumer reports which partitions Kafka gave it.

## Known limits

- The news is simulated, and so is the slow work (70 ms per article).
- The sentiment only looks for known phrases.
- Delivery is at-least-once. Duplicates are possible, and the reader has to handle them.
- The ids used to catch duplicates are in memory (the newest 20,000). After a restart of the app they are gone.
- Trending counts are also in memory. After a rebalance of the trending group, the new owner needs up to 60 seconds to have a full window.
- A crashed consumer is not started again automatically, because we want to see the effect. In production, Kubernetes or a similar tool does that.
- Owners in the dashboard are what the consumers report. Offsets, lag and group state come from Kafka.
- If a broker in the 3-broker setup is **killed** (not stopped), the news keeps flowing after a pause, but in my test the dashboard numbers stayed frozen until that broker was back.
- No login and no encryption. Ports are only open on your own computer. Do not use this setup in production.

## If something goes wrong

| Problem | Fix |
|---|---|
| Port 3000 is in use | Set `PORT=3100` in `.env` and open that port |
| Port 9092 is in use | Stop the other Kafka, or remove the `ports` lines of the `kafka` service (then the tests on your laptop do not work) |
| Lag is very high after the laptop slept | Click **+ Add consumer** until 3 are working, or start fresh with `docker compose down -v` |
| `ERR_DLOPEN_FAILED` when running without Docker | You changed the Node.js version. Run `npm ci` again |
| One line "Not coordinator" right after the start | Normal on a new broker. It is gone a second later |

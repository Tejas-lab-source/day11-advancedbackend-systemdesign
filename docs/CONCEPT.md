# Kafka, explained from zero

## 1. The problem

Think of a news website. When an article arrives, many services need it:

- one adds tags,
- one counts trending topics,
- one shows it to readers.

The simple way: the news service calls each of them, one by one. This breaks quickly.

- One service is slow, so everyone waits.
- One service is down, so it misses the article.
- Next month you build a new service. It needs last week's articles, but they are gone.

**Everyday example.** Think of a newspaper archive in a library. Every new page is put at the end of the shelf. Many people read it. Each person has their own bookmark. A slow reader does not disturb a fast one. Nobody takes pages away. A new reader can start at page one.

Kafka is that shelf.

## 2. The simple idea

- Kafka is a **log**: a list where new events are only added at the end.
- Reading does not remove an event.
- Every group of readers has its own bookmark.
- So each service reads at its own speed, and can go back and read again.

### Log vs queue

In a classic **queue**, a message is a task. One worker takes it, confirms it, and it is deleted.
In a **log**, an event is a fact that happened. It stays there for some time, no matter who has read it.

## 3. How it works, step by step

First the words:

| Word | Meaning |
|---|---|
| **Event** | One record, here one news article |
| **Broker** | One Kafka server |
| **Topic** | A named log, for example `raw-news` |
| **Partition** | A topic is split into several smaller logs. Each one is a partition |
| **Offset** | The position number of an event inside one partition: 0, 1, 2, … |
| **Producer** | A program that writes events |
| **Consumer** | A program that reads events |
| **Consumer group** | Consumers that share the work under one name |
| **Commit** | Saving the bookmark: "my group will continue at this offset" |
| **Lag** | How many events the group still has to finish |
| **Rebalance** | Kafka divides the partitions again when a consumer joins or leaves |

```mermaid
sequenceDiagram
  participant P as Producer
  participant K as Kafka (raw-news)
  participant C as Consumer (group enrichment)
  participant N as Kafka (enriched-news)
  P->>K: write article, key = "sports"
  Note over K: The key picks partition 1.<br/>The article gets offset 42.
  K-->>P: stored
  C->>K: give me new events
  K-->>C: partition 1, offset 42
  C->>C: add tags and sentiment
  C->>N: write enriched article
  N-->>C: stored
  C->>K: commit offset 43 for partition 1
  Note over K: The article stays in the log.<br/>Only the bookmark moved.
```

**Keys and partitions.** Each event can have a **key**. Kafka's client calculates a hash (a fixed number made from the key) and picks a partition with it. Same key, same partition. In our project the key is the category, so all sports articles are in one partition.

**Order.** Kafka keeps the order only **inside one partition**. There is no order between partition 0 and partition 1. So put things that need order under the same key.

**Consumer groups.** Inside a group, each partition is read by exactly one consumer. One consumer can read several partitions. So with 3 partitions, at most 3 consumers work. A 4th one is idle.
Different groups do not share. Every group gets **all** events.

**The commit.** Our group finished offset 42, so it commits 43. The committed offset means "the next event I want to read". Kafka stores these bookmarks in its own topic, called `__consumer_offsets`.

**Lag.** `lag = latest offset - committed offset`. The latest offset is the number the next new event will get. Lag that is small and stable is fine. Lag that keeps growing means the group is too slow.

**Retention.** Kafka deletes events by age or size, not because someone read them. We keep news for 24 hours (`retention.ms`). Kafka deletes in larger blocks (segments), so events can live a bit longer. There is a second mode called **compaction**: Kafka keeps at least the newest value of each key. We use it for the `trending` topic, because only the newest counts matter.

**Replay.** Events are still there, so a new group can start at the oldest one. That is a replay.

**KRaft.** The brokers must agree on things like "who leads this partition". Older versions needed a second system for this, ZooKeeper. Now Kafka does it itself, and this is called KRaft mode. Kafka 4 only has KRaft.

## 4. How our code does it

**The producer uses the category as key** (`backend/src/producer.ts`)

```ts
messages: articles.map((article) => ({ key: article.category, value: JSON.stringify(article) })),
```

**Process first, commit later** (`backend/src/consumer.ts`)

```ts
await service.onEvent(value, { topic, partition, offset: Number(message.offset) });
tracker.markDone(topic, partition, message.offset); // only now it is safe to commit
```

A timer commits the finished offsets once per second. We switched automatic commits off (`autoCommit: false`), so you can see each step in the code.

**Commit the next offset** (`backend/src/offsetTracker.ts`)

```ts
const nextOffset = (BigInt(offset) + 1n).toString();
```

**Before a partition moves away, save the progress** (`backend/src/consumer.ts`)

```ts
if (!stopping) await commit(); // last chance to save our progress before the next owner starts
```

**A replay is only a new group name** (`backend/src/server.ts`)

```ts
// A name Kafka has never seen = no committed offsets = start at the oldest event.
const groupId = `${config.prefix}replay-${new Date().toISOString().slice(11, 19).replaceAll(':', '')}`;
```

This works together with `fromBeginning: true` in `consumer.ts`. That setting is only used when a group has no bookmark yet.

**The lag** (`backend/src/lag.ts`)

```ts
const position = Math.max(committed ?? earliest, earliest);
return Math.max(0, latest - position);
```

**Why the key also helps trending** (`backend/src/services/trending.ts`). All articles of one category are in one partition. So one trending consumer sees all of them, and its count is complete, even with several trending consumers.

**Why the lag is never exactly 0.** We commit once per second and 28 articles arrive per second. So about 20 finished or fresh articles are always waiting for the next commit.

## 5. What happens when things fail

**A consumer stops cleanly.** It finishes its article, commits, and leaves the group. Kafka rebalances at once. In my runs the new owner was ready after about 2 seconds. No event is lost.

**Why does the lag grow then?** 28 articles arrive per second, so about 9 per partition. One consumer can do at most 14 per second, because each article takes 70 ms of simulated work. A consumer with one partition is fast enough. A consumer with two partitions gets about 18 and is too slow. When a third consumer is back, the group has spare speed and catches up.

**A consumer crashes.** It cannot say goodbye. Consumers send a small "I am alive" signal, the **heartbeat**. If Kafka hears nothing for the session timeout (10 seconds here), it gives the partitions to others. During that time nobody reads them.

**The duplicate.** Look at this order:

1. Article 42 is processed and written to `enriched-news`.
2. The consumer crashes **before** the commit.
3. The bookmark still says 42.
4. The next consumer processes article 42 again.

Now the article is in `enriched-news` twice. Nothing is lost, but something is doubled. If we committed **before** processing, a crash in between would lose the article. For most systems a duplicate is better than a loss.

So the reader must be **idempotent**. That means: doing it twice has the same result as doing it once. We use the article id. The dashboard skips ids it has already seen (`dashboard.ts`), and the trending window stores articles by id, so each one counts once.

The test "a crash before the commit loses nothing, but creates duplicates" proves this. 60 articles are processed, the consumer is killed before it commits, and afterwards there are exactly 60 duplicates and 0 missing articles.

### Delivery guarantees

| Guarantee | How | Risk |
|---|---|---|
| **At-most-once** | commit, then process | events can be lost |
| **At-least-once** (we use this) | process, then commit | events can be doubled |
| **Exactly-once** | Kafka transactions: the result and the new offset are written together | only inside Kafka, and more complex |

Exactly-once does not cover an email or a card payment. For those you still need an idempotent action.

**A rebalance.** With the old "eager" way, all consumers give back all partitions and the whole group stops for a moment. We use **cooperative sticky**: only the partitions that must move are taken away, the others continue. Kafka 4 also has a newer group protocol where the broker plans the assignment.

**A broker dies.** With one broker, everything waits until it is back. With three brokers, another one takes over. See the next part.

**A broken event.** If a program fails on the same event forever, the partition is stuck behind it. We log and skip broken JSON. Bigger systems move such events to a separate topic, a **dead letter topic**.

## 6. Many servers and many users

**Replication.** Each partition is copied to several brokers. The number of copies is the **replication factor**. In `docker-compose.cluster.yml` it is 3.

- One copy is the **leader**. Producers write to it, and consumers normally read from it.
- The others are **followers**. They copy from the leader.
- Followers that are up to date, together with the leader, are the **in-sync replicas (ISR)**.
- If the leader dies, an in-sync follower becomes the new leader.

**When is a write safe?** The producer uses `acks: all` (`-1` in our code): the leader answers only when all in-sync replicas have the event. `min.insync.replicas: 2` adds: refuse the write if fewer than 2 copies are in sync. With 3 copies, one broker can die and writes still work.

I tried it with the 3-broker setup. After `stop kafka-2`, the partition led by broker 2 moved to broker 3, the in-sync copies went from 3 to 2, and the lag stayed normal.

**More load.** Add partitions, then add consumers. Partitions are the limit for parallel work in one group. But be careful: when you add partitions, the same key can go to another partition, so the order of that key breaks at that moment. Plan some extra partitions from the start.

**Hot keys.** If one key gets most of the events, its partition is overloaded, and more consumers do not help. I chose six categories that spread two per partition. Real keys are often not so even.

**Many web servers.** A group shares events. If 10 web servers join one live-feed group, each one sees only a part. If every server must show everything to its own users, each server needs its own group name.

**Watching.** In production, set an alarm on lag that keeps growing. Tools like Grafana show it. More useful than the number itself is the time: how many minutes are we behind?

## 7. When to use it, and when not

**Use Kafka when**

- many services need the same events,
- you want to read old events again,
- there are a lot of events, all the time,
- order per key matters.

**Do not use Kafka when**

- you have a few background jobs, like sending emails: a queue is simpler,
- you need an answer right now: use a normal HTTP call,
- each message needs its own delay, priority or special route,
- the team is small and nobody wants to operate a cluster.

### Kafka vs RabbitMQ (Day 10)

| | Kafka (log) | RabbitMQ (classic or quorum queue) | Redis Streams | Database table as queue |
|---|---|---|---|---|
| After reading | event stays | message is deleted after the ack | stays until trimmed | you decide |
| Read again | yes, any group | no | yes, while stored | yes, if you keep rows |
| Who remembers progress | bookmark per group and partition | the broker, per message | the server, per group | your code |
| Several services | one group per service | one queue per service | one group per service | your code |
| Order | per partition | per queue, but not with several workers or retries | per stream, but not across workers | your code |
| More workers than… | partitions → idle | no such limit | no such limit | no such limit, with row locks |
| Routing, priority, delay | simple | strong | simple | your code |
| Best for | event streams, many readers | tasks and jobs | small streams when you already have Redis | small systems |

One sentence to remember: **RabbitMQ hands out tasks, Kafka keeps a history.**

The line between them is not perfectly sharp. RabbitMQ also has "streams", which work like a log. Kafka 4 also has "share groups", which work more like a queue.

## 8. Common mistakes and wrong beliefs

1. **"Kafka is a queue."** No. Reading does not delete.
2. **"Kafka keeps the order."** Only inside one partition.
3. **"More consumers are always faster."** Only up to the number of partitions.
4. **"Replay changes the topic."** No. Only the bookmark of one group is different.
5. **"A replay is always harmless."** Not if the consumer sends emails or takes money. Then it does that again too.
6. **"Committed means processed."** Only if your code commits after processing.
7. **"The idempotent producer means no duplicates."** It only stops duplicates from network retries of the producer. Our crash duplicate is a different one.
8. **"Lag must be 0."** No. It must not keep growing.
9. **"Three copies are a backup."** No. If you delete a topic, all three copies are deleted.
10. **"Kafka keeps events forever."** Only if you set it like that. The default is 7 days.

## 9. Interview questions

**1. What is the difference between a log and a queue?**
In a queue, a message is deleted after a worker confirms it. In a log, events stay until retention removes them, and every group has its own position.

**2. How does Kafka guarantee order?**
Only inside one partition. Events with the same key go to the same partition, so I choose the key by what needs order.

**3. What happens with 4 consumers and 3 partitions?**
Three work and one is idle. It is a standby: if another one fails, it can take over.

**4. What happens when a consumer dies?**
Its heartbeats stop. After the session timeout, Kafka rebalances. The new owner continues at the last committed offset, so some events can be processed twice.

**5. Commit before or after processing?**
After, for at-least-once. A crash then causes duplicates, not losses. I make the processing idempotent, for example with a unique id.

**6. What is consumer lag, and what do you do when it grows?**
It is the latest offset minus the committed offset. I check whether the consumer is slow or the traffic grew. Then I make processing faster, or add consumers up to the partition count, or plan more partitions.

**7. What are in-sync replicas?**
The copies that are up to date with the leader, including the leader. With `acks=all` and `min.insync.replicas=2`, a write is confirmed only when at least two copies have it.

**8. When would you choose RabbitMQ instead?**
For tasks that one worker does once, with routing, priorities or delays per message. I choose Kafka when many services need the same events or when I need replay.

## 10. Ten lines to read before recording

1. Kafka is a log. New events are added at the end.
2. Reading does not delete an event.
3. A topic is split into partitions, and an offset is a position in one partition.
4. Same key, same partition. Order exists only inside a partition.
5. In a group, each partition has exactly one reader.
6. Three partitions means three working consumers. The fourth is idle.
7. Lag is the latest offset minus the committed offset.
8. We commit after processing. A crash can cause a duplicate, but no loss.
9. A new group has no bookmark, so it can replay from offset 0. Others are not affected.
10. With three copies, a broker can die and an in-sync copy becomes the leader.

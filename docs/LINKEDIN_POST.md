🚀 Day 11/21 (Advanced Backend & System Design) — Kafka → Real-Time News Pipeline

Problem:
One news article arrives. Tagging, trending and the live feed all need it.

News → Tagging (slow) → Trending (waits) → Feed (waits)

One slow service slows down the rest. A service that is down misses the news.

With Kafka:

News → [ log: 0 1 2 3 4 5 ... ]
             ↑ trending   ↑ tagging   ↑ replay
Every group has its own bookmark.

How it works:
1. Events are added to the end of a log. Reading does not delete them.
2. A topic is split into partitions. Same key → same partition → order is kept there.
3. In a consumer group, each partition has one reader. With 3 partitions, a 4th consumer is idle.
4. When a consumer leaves, Kafka gives its partitions to the others. This is a rebalance.
5. Commit after processing. A crash can cause a duplicate, but the event is not lost.

Definitions:
• Offset: position of an event in a partition
• Lag: latest offset minus committed offset
• Replay: a new group reads the old events again

The Project:
A pipeline with Node.js, TypeScript, React and Kafka in KRaft mode. The news is simulated. The broker, the rebalances and the crashes are real.

I stopped one of three consumers for 20 seconds. The lag went from 24 to 137. I added a new consumer and it caught up. Then a new group replayed everything from offset 0, and the other groups did not move.

Real log lines (times removed):
[CONSUMER] enrichment-1 is asked to stop: it commits and leaves the group
[REBALANCE] enrichment-2 got raw-news/1
[LAG] enrichment=137 trending=14 live-feed=17
[REBALANCE] enrichment-4 got raw-news/1
[LAG] enrichment=24 trending=17 live-feed=20
[REPLAY] replay-205553 caught up: read 1806 old articles in 4.8 s. Other groups were not touched

My biggest lesson: RabbitMQ hands out tasks, Kafka keeps a history.

💼 Open to Backend & Distributed Systems opportunities

Code -> https://github.com/Tejas-lab-source/day11-advancedbackend-systemdesign

#Kafka #SystemDesign #BackendDevelopment #DistributedSystems #NodeJS #TypeScript

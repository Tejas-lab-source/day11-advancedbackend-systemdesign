# Recording plan

Total time: about 1 minute 35 seconds. The lag needs real time to grow, so follow the clicks closely.

## Before you record

1. Close other heavy programs. Plug in the charger.
2. Start fresh, so the numbers are small:

```bash
docker compose down -v
```

```bash
docker compose up --build
```

3. Open <http://localhost:3000>. Use a 1920×1080 screen, browser zoom 100%, full screen (`F11`, on macOS `Ctrl+Cmd+F`).
4. Choose light or dark with the button at the top right.
5. Wait **2 minutes**. The start has a small lag peak. It must leave the chart, and the replay needs some old articles.
6. Check: enrichment is "Stable", its lag is about 15 to 30, and there are 3 enrichment consumers.
7. Do the whole plan once without recording. Then add or stop consumers until 3 are left.

## The plan

| Time | Click or show | Line of the speech |
|---|---|---|
| 0:00 | Your face, or the full dashboard | "Imagine a news site…" to "…it misses the news." |
| 0:13 | Move the mouse along the flow line at the top: producer → raw-news → enrichment | "Kafka solves this with a log…" to "…takes the pages away." |
| 0:25 | Point to enrichment, trending, live-feed, then the live feed on the right | "In my project, a producer writes fake news…" |
| 0:36 | Click **Stop** next to the first enrichment consumer. Point to the Owner column: one name appears twice | "Now let's break it. I stop one consumer…" |
| 0:42 | Point to the big lag number and the rising line | "…so the lag grows. Lag means how many events are still waiting." |
| 0:50 | Click **+ Add consumer** in the enrichment card. Point to its partition, then to the falling line | "I add a new consumer…" |
| 0:58 | Click **+ Add consumer** again. Point to "idle, no partition left" | "If I add one more, it has nothing to do…" |
| 1:05 | Click **Replay from start**. Point to "First offsets: P0=0 P1=0 P2=0", then to the small lag of trending and live-feed | "Now I replay everything…" |
| 1:17 | Show the whole dashboard | "At a bigger scale…" |
| 1:25 | Your face, or the whole dashboard | "What I learned…" |

What I measured: with one consumer stopped for 20 seconds, the lag went from 17 to 131. After adding a consumer, it needed about 20 seconds to come back below 30. In the plan above the outage is shorter, so the peak is lower. If you want a higher peak, wait longer before you add the consumer and cut the video.

## Optional extra: the duplicate

Click **Crash** instead of **Stop**. The consumer turns red ("dead, Kafka still waits for it"). After about 10 seconds another consumer takes over, and the number of duplicates in the live feed card usually goes up. It can stay at 0 if the crash happened right after a commit. Then crash another one.

## If something goes wrong

| Problem | What to do |
|---|---|
| The lag does not fall | Count the working enrichment consumers. You need 3 with a partition |
| Lag is far too high | Stop recording, run `docker compose down -v`, start again |
| "This demo allows 5 consumers per group" | Stop one or two consumers first |
| The page says a broker does not answer | Run `docker compose ps`. If `kafka` is not healthy, run `docker compose restart kafka` and wait a minute |
| The page is empty | Look at the logs with `docker compose logs app` |
| The lag also grows with 3 consumers | The laptop is too busy. Put `NEWS_PER_SECOND=20` and `ENRICH_WORK_MS=95` in `.env` and start again |
| The buttons fail during recording | Show the terminal: `docker compose exec app node backend/scripts/demo.ts` |

To show the logs in a second window, without old lines:

```bash
docker compose logs app -f --tail 20
```

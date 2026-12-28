# Speech

**Word count: 227**

Imagine a news site. One article comes in, and many services need it. If I call each service directly, one slow service slows down everything. And if a service is down, it misses the news.

Kafka solves this with a log. Think of a library shelf. New pages go at the end. Every reader has their own bookmark, and nobody takes the pages away.

In my project, a producer writes fake news into Kafka. One group of consumers adds tags. Another one counts trending topics. A third one shows the live feed.

Now let's break it. I stop one consumer. Kafka gives its partition to another one. That one now has double the work, so the lag grows. Lag means how many events are still waiting.

I add a new consumer. It continues from the saved position, and the lag goes down again.

If I add one more, it has nothing to do. Three partitions means only three can work.

Now I replay everything. A new group starts at offset zero and reads all the old news. The other groups don't even notice.

At a bigger scale, you add more partitions and more consumers, and you keep three copies of the data.

What I learned: save your position after the work, not before. A crash can then give you a duplicate, but you don't lose the news.

---

# 30-second version

**Word count: 83**

Many services need the same news, but each one has its own speed. Kafka keeps the news in a log, and every group has its own bookmark.

Here I stop one consumer. Another one takes over, but it's too slow alone, so the lag grows. I add a new one, and the lag goes down.

Then a new group reads everything again from offset zero. The other groups don't notice.

That's the big difference from a queue. In Kafka, reading doesn't delete anything.

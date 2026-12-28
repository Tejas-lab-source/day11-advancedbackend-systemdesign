// Core logic, no Kafka needed. Run with: npm test
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { calculateLag } from '../src/lag.ts';
import { CATEGORIES, makeArticle, SUBJECTS } from '../src/news.ts';
import { OffsetTracker } from '../src/offsetTracker.ts';
import { enrich, findSentiment, findTags } from '../src/services/enrichment.ts';
import { TrendingWindow } from '../src/services/trending.ts';
import type { RawArticle } from '../src/types.ts';

const article = (id: string, headline: string, publishedAt = 1000): RawArticle => ({
  id, headline, publishedAt, category: 'food', source: 'test', simulated: true,
});

describe('lag', () => {
  test('is latest minus committed', () => assert.equal(calculateLag(100, 0, 60), 40));
  test('counts every stored event when nothing was committed', () => assert.equal(calculateLag(100, 20, null), 80));
  test('ignores events that retention already deleted', () => assert.equal(calculateLag(100, 90, 10), 10));
  test('is never negative', () => assert.equal(calculateLag(10, 0, 12), 0));
});

describe('offset tracker', () => {
  test('commits the NEXT offset, not the last processed one', () => {
    const tracker = new OffsetTracker();
    tracker.markDone('raw', 0, '41');
    assert.deepEqual(tracker.uncommitted(), [{ topic: 'raw', partition: 0, offset: '42' }]);
  });
  test('keeps progress that was made while a commit was on its way', () => {
    const tracker = new OffsetTracker();
    tracker.markDone('raw', 0, '1');
    const sent = tracker.uncommitted();
    tracker.markDone('raw', 0, '2');
    tracker.markCommitted(sent);
    assert.equal(tracker.uncommitted()[0]!.offset, '3');
  });
  test('forgets a partition that moved to another consumer', () => {
    const tracker = new OffsetTracker();
    tracker.markDone('raw', 0, '1');
    tracker.forget('raw', 0);
    assert.deepEqual(tracker.uncommitted(), []);
  });
});

describe('news and enrichment', () => {
  test('every generated article is marked as simulated and gets exactly its own subject as tag', () => {
    for (let i = 0; i < 300; i++) {
      const raw = makeArticle(String(i));
      const { tags } = enrich(raw, 'test');
      assert.equal(raw.simulated, true);
      assert.equal(tags.length, 1);
      assert.ok(SUBJECTS[raw.category].includes(tags[0]!));
    }
  });
  test('a subject belongs to one category only, so its count is never split', () => {
    const all = CATEGORIES.flatMap((category) => SUBJECTS[category]);
    assert.equal(new Set(all).size, all.length);
  });
  test('sentiment and tags come from known phrases', () => {
    assert.equal(findSentiment('Blue banana wins a golden spoon award'), 'positive');
    assert.equal(findSentiment('Blue banana loses its only key'), 'negative');
    assert.equal(findSentiment('Blue banana opens on a Tuesday'), 'neutral');
    assert.deepEqual(findTags('Blue banana opens on a Tuesday'), ['blue banana']);
  });
});

describe('trending window', () => {
  const add = (window: TrendingWindow, id: string, time: number, partition = 0) =>
    window.add(enrich(article(id, 'Blue banana opens on a Tuesday', time), 'test'), partition);
  const count = (window: TrendingWindow) => window.counts().get('food')?.['blue banana'] ?? 0;

  test('drops articles that are older than the window', () => {
    const window = new TrendingWindow(60_000);
    add(window, 'a', 0);
    add(window, 'b', 50_000);
    assert.equal(count(window), 2);
    add(window, 'c', 70_000);
    assert.equal(count(window), 2); // "a" left the window
  });
  test('counts an article once, even when it is delivered twice', () => {
    const window = new TrendingWindow(60_000);
    add(window, 'a', 1000);
    add(window, 'a', 1000);
    assert.equal(count(window), 1);
  });
  test('forgets the counts of a partition that moved away', () => {
    const window = new TrendingWindow(60_000);
    add(window, 'a', 1000, 0);
    add(window, 'b', 1000, 1);
    window.dropPartition(0);
    assert.equal(count(window), 1);
  });
});

import type { DashboardState } from '../../backend/src/types.ts';
import { formatNumber } from './api.ts';

const SENTIMENT_ICON = { positive: '▲', neutral: '■', negative: '▼' };

export function Trending({ tags, windowMs }: { tags: DashboardState['trending']; windowMs: number }) {
  const highest = Math.max(1, ...tags.map((tag) => tag.count));
  return (
    <section className="card">
      <h2>Trending topics <small>last {windowMs / 1000} s</small></h2>
      <ol className="trending">
        {tags.map(({ tag, category, count }) => (
          <li key={tag} title={`${tag} (${category}): ${count} articles`}>
            <span className="tag">{tag}</span>
            <span className="bar"><i style={{ width: `${(count / highest) * 100}%` }} /></span>
            <b>{count}</b>
          </li>
        ))}
        {tags.length === 0 && <li className="muted">Counting…</li>}
      </ol>
    </section>
  );
}

export function LiveFeed({ feed }: { feed: DashboardState['feed'] }) {
  return (
    <section className="card">
      <h2>
        Live feed <small>{formatNumber(feed.delivered)} delivered, showing 1 per second</small>
      </h2>
      <p className="duplicates"><b>{formatNumber(feed.duplicates)}</b> duplicates caught and skipped</p>
      <ul className="feed">
        {feed.sample.map((article) => (
          <li key={article.id}>
            <span className={`sentiment ${article.sentiment}`} title={article.sentiment}>{SENTIMENT_ICON[article.sentiment]}</span>
            <span className="headline-text">{article.headline}</span>
            <span className="muted">{article.category}</span>
          </li>
        ))}
      </ul>
    </section>
  );
}

export function EventLog({ events }: { events: DashboardState['events'] }) {
  return (
    <section className="card grow">
      <h2>What just happened</h2>
      <ul className="events">
        {events.map((event) => (
          <li key={`${event.time}${event.tag}${event.text}`}>
            <time>{new Date(event.time).toLocaleTimeString('en-GB')}</time>
            <b>{event.tag}</b> {event.text}
          </li>
        ))}
      </ul>
    </section>
  );
}

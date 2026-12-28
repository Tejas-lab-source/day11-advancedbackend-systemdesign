// Makes news that is clearly fake. Nothing here comes from the real world.
import type { Category, RawArticle, Sentiment } from './types.ts';

// Each subject is also the tag that enrichment looks for. A subject belongs to ONE category.
export const SUBJECTS: Record<Category, string[]> = {
  technology: ['robot toaster', 'talking fridge', 'invisible laptop', 'sleepy drone'],
  food: ['square pizza', 'blue banana', 'silent popcorn', 'floating soup'],
  business: ['cloud umbrella shop', 'sock subscription', 'pillow startup', 'paper boat airline'],
  sports: ['chess boxing cup', 'office chair race', 'underwater cricket', 'pillow fight league'],
  science: ['moon cheese study', 'dancing plants', 'lazy volcano', 'time machine club'],
  travel: ['elevator to nowhere', 'penguin taxi', 'backwards train', 'cardboard hotel'],
};

export const CATEGORIES = Object.keys(SUBJECTS) as Category[];

export const PHRASES: Record<Sentiment, string[]> = {
  positive: ['wins a golden spoon award', 'breaks a happy record', 'gets a standing ovation'],
  neutral: ['opens on a Tuesday', 'moves to a new street', 'publishes its yearly list'],
  negative: ['fails its first test', 'loses its only key', 'is delayed by a confused goose'],
};

const HOT_SUBJECT_LASTS_MS = 60_000;
const pick = <T>(list: T[]): T => list[Math.floor(Math.random() * list.length)]!;

export function makeArticle(id: string, now = Date.now()): RawArticle {
  const category = pick(CATEGORIES);
  const subjects = SUBJECTS[category];
  // Every minute another subject becomes "hot", so the trending list keeps changing.
  const hot = subjects[Math.floor(now / HOT_SUBJECT_LASTS_MS) % subjects.length]!;
  const subject = Math.random() < 0.4 ? hot : pick(subjects);
  const sentiment = pick<Sentiment>(['positive', 'neutral', 'negative']);
  const phrase = pick(PHRASES[sentiment]);
  return {
    id,
    category,
    headline: `${subject[0]!.toUpperCase()}${subject.slice(1)} ${phrase}`,
    source: 'The Daily Placeholder',
    publishedAt: now,
    simulated: true,
  };
}

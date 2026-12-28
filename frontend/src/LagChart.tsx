import { type PointerEvent, useState } from 'react';
import { formatNumber } from './api.ts';

const WIDTH = 700;
const HEIGHT = 160;
const LEFT = 48;
const BOTTOM = 26;
const TOP = 12;
const SPAN_MS = 120_000;

/** Total lag of the enrichment group during the last two minutes. */
export function LagChart({ points }: { points: { time: number; lag: number }[] }) {
  const [hovered, setHovered] = useState<number | null>(null);
  const last = points.at(-1);
  if (!last) return null;

  // Scale the top to a round number, and never below 60, so normal noise stays small.
  const highest = Math.max(60, ...points.map((point) => point.lag));
  const step = [20, 50, 100, 200, 500, 1000, 2000, 5000].find((size) => highest / size <= 4) ?? Math.ceil(highest / 4);
  const top = Math.ceil(highest / step) * step;
  const x = (time: number) => WIDTH - 12 - ((last.time - time) / SPAN_MS) * (WIDTH - LEFT - 12);
  const y = (lag: number) => HEIGHT - BOTTOM - (lag / top) * (HEIGHT - BOTTOM - TOP);
  const ticks = Array.from({ length: top / step + 1 }, (_, i) => i * step);
  const line = points.map((point) => `${x(point.time).toFixed(1)},${y(point.lag).toFixed(1)}`).join(' ');

  const onMove = (event: PointerEvent<SVGSVGElement>) => {
    const box = event.currentTarget.getBoundingClientRect();
    const pointerX = ((event.clientX - box.left) / box.width) * WIDTH;
    const nearest = points.reduce((best, point) => (Math.abs(x(point.time) - pointerX) < Math.abs(x(best.time) - pointerX) ? point : best));
    setHovered(nearest.time);
  };
  const shown = points.find((point) => point.time === hovered);

  return (
    <svg className="chart" viewBox={`0 0 ${WIDTH} ${HEIGHT}`} role="img" aria-label={`Lag in the last 2 minutes, now ${last.lag}`}
      onPointerMove={onMove} onPointerLeave={() => setHovered(null)}>
      {ticks.map((tick) => (
        <g key={tick}>
          <line className={tick === 0 ? 'axis' : 'grid'} x1={LEFT} x2={WIDTH - 12} y1={y(tick)} y2={y(tick)} />
          <text x={LEFT - 8} y={y(tick) + 5} textAnchor="end">{formatNumber(tick)}</text>
        </g>
      ))}
      <text x={LEFT} y={HEIGHT - 4}>2 min ago</text>
      <text x={WIDTH - 12} y={HEIGHT - 4} textAnchor="end">now</text>
      <polyline className="line" points={line} />
      <circle className="dot" cx={x(last.time)} cy={y(last.lag)} r="5" />
      {shown && (
        <g>
          <line className="axis" x1={x(shown.time)} x2={x(shown.time)} y1={TOP} y2={HEIGHT - BOTTOM} />
          <circle className="dot" cx={x(shown.time)} cy={y(shown.lag)} r="5" />
          <text className="value" x={x(shown.time) + (x(shown.time) > WIDTH / 2 ? -10 : 10)} y={TOP + 12} textAnchor={x(shown.time) > WIDTH / 2 ? 'end' : 'start'}>
            lag {formatNumber(shown.lag)}, {Math.round((last.time - shown.time) / 1000)} s ago
          </text>
        </g>
      )}
    </svg>
  );
}

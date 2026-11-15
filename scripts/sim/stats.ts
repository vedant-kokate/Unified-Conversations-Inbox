/** Latency + error bookkeeping for the load simulation: per operation, plus named rolling windows. */
export interface Summary { count: number; errors: number; p50: number; p95: number; p99: number; max: number }

const pct = (sorted: number[], p: number) => sorted[Math.min(sorted.length - 1, Math.floor(p * sorted.length))] ?? 0;

export function summarize(latencies: number[], errors: number): Summary {
  const s = [...latencies].sort((a, b) => a - b);
  const r = (n: number) => Math.round(n * 10) / 10;
  return { count: s.length, errors, p50: r(pct(s, 0.5)), p95: r(pct(s, 0.95)), p99: r(pct(s, 0.99)), max: r(s.at(-1) ?? 0) };
}

export class Stats {
  private ops = new Map<string, { lat: number[]; errors: number; codes: Record<string, number> }>();
  private windows = new Map<string, { lat: number[]; errors: number }>();

  record(op: string, ms: number, ok: boolean, code: number | string) {
    let o = this.ops.get(op);
    if (!o) this.ops.set(op, (o = { lat: [], errors: 0, codes: {} }));
    o.lat.push(ms);
    o.codes[code] = (o.codes[code] ?? 0) + 1;
    if (!ok) o.errors++;
    for (const w of this.windows.values()) {
      w.lat.push(ms);
      if (!ok) w.errors++;
    }
  }

  /** Summary of everything recorded since the last take(name), then reset that window. */
  take(name: string): Summary {
    const w = this.windows.get(name) ?? { lat: [], errors: 0 };
    this.windows.set(name, { lat: [], errors: 0 });
    return summarize(w.lat, w.errors);
  }

  byOp() {
    return Object.fromEntries([...this.ops].sort().map(([op, o]) => [op, { ...summarize(o.lat, o.errors), codes: o.codes }]));
  }

  total(): Summary {
    const all = [...this.ops.values()];
    return summarize(all.flatMap((o) => o.lat), all.reduce((n, o) => n + o.errors, 0));
  }
}

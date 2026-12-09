/** Relative time for narrative timestamps ("5 min ago"); beyond 30 days the
 *  absolute ISO date. Future/negative input reads as "just now". */
export function timeAgo(epochMs: number, nowMs: number = Date.now()): string {
  const delta = nowMs - epochMs;
  if (delta < 60_000) return "just now";
  if (delta < 3_600_000) return `${Math.floor(delta / 60_000)} min ago`;
  if (delta < 86_400_000) return `${Math.floor(delta / 3_600_000)} h ago`;
  if (delta < 30 * 86_400_000) return `${Math.floor(delta / 86_400_000)} d ago`;
  return new Date(epochMs).toISOString().slice(0, 10);
}
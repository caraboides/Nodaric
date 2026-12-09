import { timeAgo } from "./time";

const NOW = 1_700_000_000_000;

it("formats relative times", () => {
  expect(timeAgo(NOW - 30_000, NOW)).toBe("just now"); // < 60 s
  expect(timeAgo(NOW - 5 * 60_000, NOW)).toBe("5 min ago"); // < 1 h
  expect(timeAgo(NOW - 3 * 3_600_000, NOW)).toBe("3 h ago"); // < 24 h
  expect(timeAgo(NOW - 2 * 86_400_000, NOW)).toBe("2 d ago"); // < 30 d
  expect(timeAgo(NOW - 40 * 86_400_000, NOW)).toBe("2023-10-05"); // >= 30 d: ISO date
});

it("treats future input (negative delta) as just now", () => {
  expect(timeAgo(NOW + 5_000, NOW)).toBe("just now");
});
# Status indicator design — cluster writability

Status: Implemented (see `docs/plans/2026-12-12-status-indicator.md`).

## Intent

The Status view shows writability twice and both look broken: a Bootstrap
progress bar with the text "Cluster writable" embedded in it (width 100 % /
30 % — a progress bar is a lie for a boolean state), plus a floating
"Writing allowed" badge above the member table. Replace both with one clear
indicator: Tabler's `status-indicator` (dot with pulsing rings), chosen by
the operator over a title badge and an alert banner.

## Goals / non-goals

- Goal: one source of truth for writability, obvious at a glance, inside the
  2026-12-09 design contract (soft colors, view title layer, 8px rhythm).
- Non-goal: no change to the `/v1/status` payload, other views, or
  dependencies.

## Approaches

1. Soft badge-dot in the title row — rejected by operator (too subtle).
2. Tabler alert banner between cards and table — rejected (a permanent
   banner is noise and competes with "one solid primary per view").
3. Tabler `status-indicator` with animated rings — **chosen by operator**.

## Design

- Placement: Status view title row, right-aligned (`ms-auto`): dot + label.
  The indicator belongs to the Status view, so it disappears when another
  view is active (unchanged behavior vs. the old bar).
- Writable: green (`var(--tblr-success)`), pulsing
  (`status-indicator-animated`), label "Writable".
- Read-only: amber (`var(--tblr-warning)`), steady (no pulse), label
  "Read-only". Pulse only while healthy is my call: pulse reads "live/ok",
  steady reads "needs attention".
- Colors via an inline `--tblr-status-color` custom property on the
  indicator (Tabler resolves the theme-aware vars in light and dark; no new
  CSS file).
- Removed: the progress bar in `App.tsx` and the writability badge in
  `StatusTable.tsx`.
- Accessibility: the dot is `aria-hidden` (decorative); the label text
  carries the state. No `aria-live` — status polls every 5 s and would
  announce constantly.

## Left for the builder

- Update `App.test.tsx` ("Cluster writable" → "Writable", both assertions).
- Drop the write-lock test in `StatusTable.test.tsx` (badge moved out).
- Visual check on the dev cluster, light + dark theme.
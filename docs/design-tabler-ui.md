# Design — Tabler UI Redesign (admin console)

Date: 2026-12-09 · Status: Implemented (see `docs/plans/2026-12-09-tabler-ui.md`) · Scope: frontend only (`ui/`)

## Intent and why

The admin console uses CoreUI (React components + CoreUI CSS) with a plain
row of top tabs. The operator finds the look dated and wants the UI switched
to **Tabler** (latest release line — 1.8.x on npm at writing time) with the
classic Tabler dashboard layout: **left sidebar + topbar**, light/dark theme
selectable. Everything must keep working identically — this is a look-and-feel
replacement, not a feature change.

## Goals

- Restyle every surface (login, status, rebuild, buckets, users, file browser)
  with the Tabler design language: sidebar nav, topbar, cards, tables, badges,
  buttons, forms, progress bars.
- Sidebar navigation replaces the top tab row (Status / Rebuild / Buckets /
  Users), each entry with a Tabler icon.
- Topbar carries the cluster/node identity + version + uptime summary (today
  in the page heading) and a light/dark theme toggle.
- Dark mode via `data-bs-theme` on `<html>`, toggle persisted in
  `localStorage`; default light.
- All functionality preserved at the API level: `ui-api.ts`, types, and all
  business logic / state / hooks untouched; endpoints, error shapes, and flows
  identical (create/revoke/delete secret, plaintext-once download/copy,
  409 `has_secrets` surfaced, login gate, CSRF header, 401 handler).
- The test suite stays meaningful and green: vitest + testing-library adapted
  to the new markup; existing `testid`s kept; mock-fetch patterns unchanged.
- Gates: `npx vitest run` green, `npx tsc --noEmit` clean; backend gates
  (cargo, acceptance scripts) untouched by construction.

## Non-goals

- No new features: no logout button, no URL routing/deep links, no settings
  page, no charts, no i18n.
- No backend/Rust changes of any kind (routes, config SM, SigV4 untouched).
- No state-management or router library (SPA view-state like today).
- No pixel-perfect mobile work beyond Tabler's built-in responsive behavior
  (sidebar collapses on narrow viewports — accept the default).

## Constraints

- Stack stays: React 18 + TypeScript + Vite + vitest/testing-library in `ui/`.
- Tabler is pure CSS/JS — there is no official React component library. The
  migration replaces every `@coreui/*` component usage with semantic HTML +
  Tabler classes. `@coreui/react` and `@coreui/coreui` are removed.
- New dependencies: `@tabler/core` (latest 1.8.x) and `@tabler/icons-react`
  (official icon set, used sparingly: nav, theme toggle, obvious actions).
- Dialogs stay inline, state-driven cards (existing house pattern, no
  portals) restyled with Tabler card classes.
- Simple English for all UI strings; repo conventions (conventional commits,
  trailing newlines) apply.

## Approaches considered

1. **A — full Tabler dashboard (chosen).** New sidebar + topbar shell, all
   panels restyled. The operator explicitly picked this ("Nimm die neuste
   Version von tabler und dann A"). Biggest visual payoff; the Tabler look is
   the reason for the switch.
2. **B — keep the top tabs, restyle only.** Smaller diff, but likely still
   "the same, prettier" — rejected by the operator.
3. **CSS-only swap (keep CoreUI components, add Tabler CSS).** Not viable:
   CoreUI components expect CoreUI CSS classes; mixing frameworks yields
   broken styling. A markup rewrite is unavoidable.

## Decisions made (controller calls — vetoable)

- **Version:** `@tabler/core@^1.8` (operator: "die neuste Version"; npm shows
  1.8.2. An earlier mention of 1.7 is superseded.)
- **Icons:** include `@tabler/icons-react` for nav + theme toggle + a few
  clear action buttons. Minimal use, no decorative sprawl.
- **Dark mode:** ship the light/dark toggle with localStorage persistence
  (Tabler supports it natively via `data-bs-theme`; near-free win).
- **Shell:** sidebar header shows the brand ("Nodaric") + cluster id; nav
  items switch a view-state variable (same mechanism as today's tabs);
  topbar holds the node/version/uptime summary + theme toggle.
- **Login screen:** centered Tabler card, same credential flow and wiring.
- **Tests:** keep the intent of all existing test cases; adapt queries to the
  new markup; keep existing `testid`s (e.g. `secret-row-*`); no coverage cut.

## Left to the implementer

- Exact Tabler class mapping per component (`.btn`, `.table`, `.card`,
  `.badge bg-*`, `.progress`, `.form-control`, …) and visual polish
  (spacing, emphasis, status colors: Active/Success green, Revoked muted,
  writable success, read-only warning).
- Whether any Tabler JS bundle is needed for interactive bits (expected: NO —
  all interactions are React state-driven; verify with an early build smoke).
- Sidebar collapse behavior on small viewports (accept the Tabler default
  unless trivially better).
- File layout: extract a small `AppShell`/`Sidebar` component from `App.tsx`
  if it keeps files readable (builder discretion; do not over-abstract).

## Acceptance criteria

- Fresh UI build + `dev-cluster.sh`: login → sidebar with four entries; each
  view renders its data (status table + writability bar; rebuild panel;
  buckets list + file browser; users + secrets with masked values, badges,
  lifecycle dialogs incl. plaintext-once download/copy and the blocked-delete
  reason).
- Theme toggle switches light/dark and survives a reload.
- Login gate + CSRF + 401 handling behave exactly as before.
- `cd ui && npx vitest run` green (adapted tests), `npx tsc --noEmit` clean.
- Zero Rust changes in the diff.
- Simple English in all UI strings; no work email anywhere.
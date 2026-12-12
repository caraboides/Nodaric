# Cluster Status Indicator Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the two redundant writability indicators on the Status view (progress bar with embedded text + floating table badge) with one Tabler `status-indicator` (dot with pulsing rings) plus label in the view title row.

**Architecture:** New tiny component `ClusterStatus` with two states (writable / read-only), rendered right-aligned in the Status view title row. The old progress bar in `App.tsx` and the writability badge in `StatusTable.tsx` are deleted. No payload, routing, or dependency changes.

**Tech Stack:** React 18 + TypeScript, Vitest + @testing-library/react, Tabler Core 1.8.2 CSS classes (`status-indicator`, `status-indicator-animated`, `status-indicator-circle`; already imported via `ui/src/main.tsx`).

**Spec:** `docs/design-status-indicator.md`

## Global Constraints

- UI strings in simple English: exactly "Writable" and "Read-only".
- Design contract 2026-12-09: state chips stay soft-colored; the dot is decorative (`aria-hidden="true"`); no icon-only controls; 8px rhythm (`gap-2`).
- No `aria-live` on the indicator — `/v1/status` polls every 5 s and would announce constantly.
- No new dependencies; no new CSS file.
- Colors via inline `--tblr-status-color` custom property: `var(--tblr-success)` (writable) / `var(--tblr-warning)` (read-only). Tabler resolves both theme-aware in light and dark.
- Pulse only while writable (`status-indicator-animated`); read-only is steady.
- Tests run with `cd ui && npx vitest run <path>` (vitest; `npm test` watches).

## Review Focus

- Read-only must be visually distinct from writable (amber, no pulse): pinned by `ClusterStatus.test.tsx` (animation class absent) + the visual check in Task 2 Step 6.
- Indicator must exist only in the Status view: pinned by the existing `App.test.tsx` assertion that the label disappears after switching views (updated in Task 2).
- `prefers-reduced-motion`: Tabler CSS already disables the pulse animation; nothing to build, visual check only.
- jsdom drops custom CSS properties: never assert `--tblr-status-color` in tests; color correctness is the visual check's job, label + animation class are the tests' job.

---

### Task 1: ClusterStatus component

**Files:**
- Create: `ui/src/ClusterStatus.tsx`
- Test: `ui/src/ClusterStatus.test.tsx`

**Interfaces:**
- Consumes: nothing.
- Produces: `ClusterStatus({ writable }: { writable: boolean })` — renders a flex row (`d-flex align-items-center gap-2`): Tabler status-indicator dot (three `status-indicator-circle` children, `aria-hidden`) + `fw-semibold` label. Task 2 imports it by this name and prop.

- [ ] **Step 1: Write the failing test** — create `ui/src/ClusterStatus.test.tsx`:

```tsx
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { ClusterStatus } from "./ClusterStatus";

describe("ClusterStatus", () => {
  it("shows a pulsing dot and Writable while writes are accepted", () => {
    const { container } = render(<ClusterStatus writable />);
    expect(screen.getByText("Writable")).toBeInTheDocument();
    expect(container.querySelector(".status-indicator-animated")).not.toBeNull();
  });

  it("shows a steady dot and Read-only while writes are locked", () => {
    const { container } = render(<ClusterStatus writable={false} />);
    expect(screen.getByText("Read-only")).toBeInTheDocument();
    expect(container.querySelector(".status-indicator-animated")).toBeNull();
  });

  it("keeps the dot decorative with three rings", () => {
    const { container } = render(<ClusterStatus writable />);
    const dot = container.querySelector(".status-indicator");
    expect(dot?.getAttribute("aria-hidden")).toBe("true");
    expect(dot?.querySelectorAll(".status-indicator-circle")).toHaveLength(3);
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ui && npx vitest run src/ClusterStatus.test.tsx`
Expected: FAIL — cannot resolve `./ClusterStatus`.

- [ ] **Step 3: Implement `ui/src/ClusterStatus.tsx`**

```tsx
import type { CSSProperties } from "react";

/** Cluster writability as a Tabler status indicator (spec:
 *  docs/design-status-indicator.md): pulsing green dot while writes are
 *  accepted, steady amber while locked. The dot is decorative — the label
 *  carries the state; no aria-live because status polls every 5 s. */
export function ClusterStatus({ writable }: { writable: boolean }) {
  return (
    <span className="d-flex align-items-center gap-2">
      <span
        className={`status-indicator${writable ? " status-indicator-animated" : ""}`}
        aria-hidden="true"
        style={
          {
            "--tblr-status-color": writable
              ? "var(--tblr-success)"
              : "var(--tblr-warning)",
          } as CSSProperties
        }
      >
        <span className="status-indicator-circle" />
        <span className="status-indicator-circle" />
        <span className="status-indicator-circle" />
      </span>
      <span className="fw-semibold">{writable ? "Writable" : "Read-only"}</span>
    </span>
  );
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd ui && npx vitest run src/ClusterStatus.test.tsx`
Expected: PASS (3 tests).

- [ ] **Step 5: Commit**

```bash
git add ui/src/ClusterStatus.tsx ui/src/ClusterStatus.test.tsx
git commit -m "feat(ui): ClusterStatus — Tabler status indicator for cluster writability"
```

### Task 2: Wire into the Status view, remove the old indicators

**Files:**
- Modify: `ui/src/App.test.tsx` (lines 92 and 115)
- Modify: `ui/src/StatusTable.test.tsx` (remove the test at lines 32-35)
- Modify: `ui/src/App.tsx` (title row ~130-133; delete the progress-bar block ~135-151)
- Modify: `ui/src/StatusTable.tsx` (delete the badge at lines 17-20)

**Interfaces:**
- Consumes: `ClusterStatus({ writable }: { writable: boolean })` from Task 1.
- Produces: nothing new (view-only change).

- [ ] **Step 1: Update the tests to the new contract (RED)**

`ui/src/App.test.tsx`: line 92 `screen.getByText("Cluster writable")` → `screen.getByText("Writable")`; line 115 `screen.queryByText("Cluster writable")` → `screen.queryByText("Writable")`.
`ui/src/StatusTable.test.tsx`: delete the whole test `it("shows the write lock when not writable", …)` — that behavior now lives in `ClusterStatus.test.tsx`.

Run: `cd ui && npx vitest run src/App.test.tsx src/StatusTable.test.tsx`
Expected: App.test FAILS on missing "Writable"; StatusTable.test passes.

- [ ] **Step 2: Render ClusterStatus in the Status title row and delete the progress bar (`ui/src/App.tsx`)**

Inside the status-view `<h2>` (the one with `IconActivity` + "Status"), after the "Status" text add:

```tsx
<span className="ms-auto">
  <ClusterStatus writable={status.writable} />
</span>
```

Delete the entire `<div className="row mb-4">` block that holds the `progress` / `progress-bar` div (the one with `aria-label="Cluster writability"`). Add `import { ClusterStatus } from "./ClusterStatus";` next to the other panel imports.

- [ ] **Step 3: Delete the writability badge in `ui/src/StatusTable.tsx`**

Remove the `<span className={...badge...}>Writing allowed / Writing locked</span>` element (the first child of the returned fragment). Nothing else in the file changes.

- [ ] **Step 4: Run the full UI suite**

Run: `cd ui && npx vitest run`
Expected: all suites green, including App.test ("Writable" present in status view, absent after switching) and the new ClusterStatus tests.

- [ ] **Step 5: Commit**

```bash
git add ui/src/App.tsx ui/src/App.test.tsx ui/src/StatusTable.tsx ui/src/StatusTable.test.tsx
git commit -m "feat(ui): status indicator in the Status title row; drop progress bar and table badge"
```

- [ ] **Step 6: Visual check (operator's pixel check)**

Start the cluster: `./scripts/dev-cluster.sh` from the repo root (it rebuilds `ui/dist` automatically when frontend sources are newer). Open http://127.0.0.1:8091 (admin token printed in `/tmp/opencode/dev-cluster.log`). Check in light AND dark theme: pulsing green dot + "Writable" at the right of the Status title; no progress bar; no badge above the member table. Operator confirms; then stop the cluster on request.
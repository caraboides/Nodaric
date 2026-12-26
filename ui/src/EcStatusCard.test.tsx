import { render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { EcStatusCard, EcStatusPanel } from "./EcStatusCard";
import type { RebuildJob, RebuildReport, StatusResponse } from "./types";

/** EC-hybrid plan, Task 11: the "Erasure coding" card pins the binding
 *  design principle — degraded count + read tolerance + the red risk state
 *  (from the Task 5/6 `degraded_ec_no_target` signal) + efficiency phrased
 *  as a benefit, soft badges (bg-*-lt), simple English. */

const STATUS: StatusResponse = {
  node_id: "node-a",
  cluster_id: "c1",
  version: "0.4.2",
  uptime_s: 3600,
  writable: true,
  buckets: [
    { name: "media", factor: 3, owner: "admin", created_at: 1_700_000_000, protection: { Erasure: { k: 2, m: 1 } } },
    { name: "docs", factor: 3, owner: "admin", created_at: 1_700_000_000, protection: { Replication: { factor: 3 } } },
  ],
  objects: 10,
  members: [],
  shards: 3,
  shard_map_version: 5,
  config_leader: "node-a",
  meta_stats: null,
  gc_health: null,
  chunk_bytes: 1536,
};

const EMPTY_REPORT: RebuildReport = {
  coordinator: null,
  jobs: [],
  history: [],
  degraded_ec_no_target: [],
};

const RUNNING_JOB: RebuildJob = {
  id: 1,
  from: ["127.0.0.1:9001"],
  to: "aabb",
  chunk_hex: "cc",
  object: "dd",
  bytes_total: 100,
  bytes_done: 50,
  mb_per_s: 1,
  pct: 50,
  eta_s: 2,
  state: "running",
  attempts: 0,
  sources_observed: true,
};

describe("EcStatusCard", () => {
  it("renders the healthy state with tolerance and efficiency as a benefit", () => {
    render(<EcStatusCard status={STATUS} report={EMPTY_REPORT} />);

    // Health: soft success badge + plain sentence (design contract).
    expect(screen.getByText("healthy")).toHaveClass("badge", "bg-success-lt");
    expect(screen.getByText("All stripes healthy — no shard is missing.")).toBeInTheDocument();

    // Read tolerance: what EC(2,1) buys, plain.
    expect(screen.getByText("EC(2,1): survives 1 node loss")).toBeInTheDocument();

    // Efficiency: the overhead ratio as a BENEFIT (vs 3 copies), plus the
    // replication bucket stated honestly, plus the physical bytes.
    expect(screen.getByText("EC(2,1): 1.5× storage — saves 50% vs 3 copies")).toBeInTheDocument();
    expect(screen.getByText("Replication ×3: every object stored 3 times")).toBeInTheDocument();
    expect(screen.getByText("On this node: 1 KiB of chunk data")).toBeInTheDocument();
  });

  it("surfaces the risk state prominently when degraded stripes have no rebuild target", () => {
    const report: RebuildReport = {
      ...EMPTY_REPORT,
      degraded_ec_no_target: [
        { object_key: "aa", shard: "bb", missing_owner: "cc" },
        { object_key: "dd", shard: "ee", missing_owner: "ff" },
      ],
    };
    render(<EcStatusCard status={STATUS} report={report} />);

    // Loud, plain, honest (binding principle): count + the cliff, in a red
    // soft box with role=alert.
    const alert = screen.getByRole("alert");
    expect(alert).toHaveClass("bg-danger-lt");
    expect(
      screen.getByText("2 stripes are degraded — one more node failure loses data."),
    ).toBeInTheDocument();
    expect(
      screen.getByText("No rebuild target — a separate node is needed. The data stays safe until one more node fails."),
    ).toBeInTheDocument();
    // No "healthy" badge while the system is vulnerable.
    expect(screen.queryByText("healthy")).toBeNull();
  });

  it("uses the singular for one degraded stripe", () => {
    const report: RebuildReport = {
      ...EMPTY_REPORT,
      degraded_ec_no_target: [{ object_key: "aa", shard: "bb", missing_owner: "cc" }],
    };
    render(<EcStatusCard status={STATUS} report={report} />);
    expect(
      screen.getByText("1 stripe is degraded — one more node failure loses data."),
    ).toBeInTheDocument();
  });

  it("shows 'the system is repairing itself' while rebuild jobs run", () => {
    render(<EcStatusCard status={STATUS} report={{ ...EMPTY_REPORT, jobs: [RUNNING_JOB] }} />);

    expect(screen.getByText("repairing")).toHaveClass("badge", "bg-info-lt");
    expect(
      screen.getByText("The system is repairing itself — 1 shard is rebuilding."),
    ).toBeInTheDocument();
  });

  it("guides instead of crashing without buckets or physical bytes", () => {
    render(
      <EcStatusCard status={{ ...STATUS, buckets: [], chunk_bytes: null }} report={EMPTY_REPORT} />,
    );

    expect(screen.getByText("No erasure-coded buckets yet — protection is set per bucket.")).toBeInTheDocument();
    expect(screen.getByText("No buckets yet.")).toBeInTheDocument();
    expect(screen.queryByText(/On this node/)).toBeNull();
  });

  it("keeps tolerance + efficiency rendering while the health is unknown", () => {
    render(<EcStatusCard status={STATUS} report={null} error="404" />);

    expect(screen.getByText(/Health unknown — rebuild telemetry unreachable/)).toBeInTheDocument();
    // The status-derived sections still tell the story.
    expect(screen.getByText("EC(2,1): survives 1 node loss")).toBeInTheDocument();
    expect(screen.getByText("EC(2,1): 1.5× storage — saves 50% vs 3 copies")).toBeInTheDocument();
  });
});

describe("EcStatusPanel (polling container)", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it("renders the risk state from the /api/v1/rebuild degraded signal", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({
        ok: true,
        json: async () => ({
          ...EMPTY_REPORT,
          degraded_ec_no_target: [{ object_key: "aa", shard: "bb", missing_owner: "cc" }],
        }),
      }),
    );
    render(<EcStatusPanel status={STATUS} />);

    // The degraded count comes from the existing Task 5/6 endpoint — one
    // source of truth, no second detection path.
    expect(await screen.findByRole("alert")).toHaveClass("bg-danger-lt");
    expect(
      screen.getByText("1 stripe is degraded — one more node failure loses data."),
    ).toBeInTheDocument();
  });
});
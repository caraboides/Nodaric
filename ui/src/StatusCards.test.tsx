import { render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { StatusCards } from "./StatusCards";
import type { StatusResponse } from "./types";

const FULL: StatusResponse = {
  node_id: "node-a",
  cluster_id: "c1",
  version: "0.4.2",
  uptime_s: 3600,
  writable: true,
  buckets: [],
  objects: 12480,
  members: [],
  shards: 64,
  shard_map_version: 12,
  config_leader: "node-a",
  meta_stats: null,
  gc_health: {
    state: "healthy",
    consecutive_failures: {},
    last_error: null,
    last_success_ms: 1_700_000_000_000,
  },
  chunk_bytes: 4096,
};

describe("StatusCards", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("renders the overview from the full status", () => {
    // Fix the clock so the GC last-success relative text is deterministic.
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(FULL.gc_health!.last_success_ms! + 5 * 86_400_000);

    render(<StatusCards status={FULL} />);

    expect(screen.getByText("12,480")).toBeInTheDocument(); // objects
    expect(screen.getByText("64")).toBeInTheDocument(); // shards
    expect(screen.getByText("Config v12")).toBeInTheDocument();
    expect(screen.getByText("node-a")).toBeInTheDocument(); // leader
    expect(screen.getByText("healthy")).toHaveClass("badge", "bg-success-lt");
    expect(screen.getByText("last pass 5 d ago")).toBeInTheDocument();
  });

  // Review Focus #3: follower / no-[raft] node — null fields get guidance,
  // never a crash.
  it("guides instead of crashing when the fields are null", () => {
    render(
      <StatusCards status={{ ...FULL, objects: null, config_leader: null, gc_health: null }} />,
    );

    expect(screen.getByText("—")).toBeInTheDocument();
    expect(screen.getByText("Not elected")).toBeInTheDocument();
    expect(screen.getByText("Leader only")).toBeInTheDocument();
  });
});
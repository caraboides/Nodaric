import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { StatusTable } from "./StatusTable";
import type { StatusResponse } from "./types";

const sample: StatusResponse = {
  node_id: "aaaa",
  cluster_id: "test",
  version: "0.1.0",
  uptime_s: 12,
  writable: false,
  buckets: [],
  objects: null,
  members: [
    { node_id: "aaaa", addr: "127.0.0.1:9001", state: "alive", metadata_weight: 5000, data_weight: 5000 },
    { node_id: "bbbb", addr: "127.0.0.1:9002", state: "alive", metadata_weight: 5000, data_weight: 5000 },
    { node_id: "cccc", addr: "127.0.0.1:9003", state: "suspect", metadata_weight: 5000, data_weight: 5000 },
  ],
  shards: 0,
  shard_map_version: 0,
  config_leader: null,
  meta_stats: null,
  gc_health: null,
};

describe("StatusTable", () => {
  it("renders one row per member plus header", () => {
    render(<StatusTable status={sample} />);
    expect(screen.getAllByRole("row")).toHaveLength(4);
  });

  it("shows the write lock when not writable", () => {
    render(<StatusTable status={sample} />);
    expect(screen.getByText("Writing locked")).toBeInTheDocument();
  });

  it("shows member count and peer states", () => {
    render(<StatusTable status={sample} />);
    expect(screen.getByText("cccc")).toBeInTheDocument();
    expect(screen.getByText("suspect")).toBeInTheDocument();
  });

  // Structural pin (Tabler migration, ruling P2; design pass: SOFT badges):
  // the writability state stays a .badge with the soft bg-success-lt/
  // bg-warning-lt semantics, and the member list a .table element.
  it("marks writability as a Tabler badge and lists members in a .table", () => {
    const { unmount } = render(<StatusTable status={sample} />);
    expect(document.querySelector(".badge.bg-success-lt, .badge.bg-warning-lt")).not.toBeNull();
    expect(document.querySelector(".table")).toBeInTheDocument();
    unmount();
    render(<StatusTable status={{ ...sample, writable: true }} />);
    expect(document.querySelector(".badge.bg-success-lt")).not.toBeNull();
  });
});

import { render, screen, within } from "@testing-library/react";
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

  it("marks the config leader row with a leader badge", () => {
    render(<StatusTable status={{ ...sample, config_leader: "bbbb" }} />);
    const leaderRow = screen.getByText("bbbb").closest("tr");
    expect(within(leaderRow!).getByText("leader")).toHaveClass("badge", "bg-primary-lt");
    const otherRow = screen.getByText("aaaa").closest("tr");
    expect(within(otherRow!).queryByText("leader")).toBeNull();
  });

  it("renders member states as soft badges", () => {
    const withAllStates: StatusResponse = {
      ...sample,
      members: [
        { ...sample.members[0], state: "alive" },
        { node_id: "cccc", addr: "127.0.0.1:9003", state: "suspect", metadata_weight: 5000, data_weight: 5000 },
        { node_id: "dddd", addr: "127.0.0.1:9004", state: "dead", metadata_weight: 5000, data_weight: 5000 },
      ],
    };
    render(<StatusTable status={withAllStates} />);
    expect(screen.getByText("alive")).toHaveClass("badge", "bg-success-lt");
    expect(screen.getByText("suspect")).toHaveClass("badge", "bg-warning-lt");
    expect(screen.getByText("dead")).toHaveClass("badge", "bg-danger-lt");
  });

  it("lists write rates per group when the leader reports them", () => {
    render(
      <StatusTable
        status={{
          ...sample,
          meta_stats: [
            { group_id: 1, size_bytes: 1572864, writes_1s: 42 },
            { group_id: 2, size_bytes: 512, writes_1s: 0 },
          ],
        }}
      />,
    );
    expect(screen.getByText("Write rates")).toBeInTheDocument();
    expect(screen.getByText("group 1")).toBeInTheDocument();
    expect(screen.getByText("1.5 MiB")).toBeInTheDocument();
    expect(screen.getByText("42 writes/s")).toBeInTheDocument();
    expect(screen.getByText("512 B")).toBeInTheDocument();
  });

  it("guides to the leader when write rates are unavailable", () => {
    render(<StatusTable status={sample} />);
    expect(screen.getByText("Available on the config leader")).toBeInTheDocument();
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

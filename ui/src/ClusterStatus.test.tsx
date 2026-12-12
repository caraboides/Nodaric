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
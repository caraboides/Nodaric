import { IconBox, IconCrown, IconRecycle, IconStack2 } from "@tabler/icons-react";
import { timeAgo } from "./time";
import type { StatusResponse } from "./types";

/** Overview cards for the Status view (design 2026-12-09, package A):
 *  objects, shards + config version, config leader, chunk-GC health — all
 *  from data /v1/status already sends. Null fields (follower / no [raft])
 *  get guidance text, never a crash. */
export function StatusCards({ status }: { status: StatusResponse }) {
  const gc = status.gc_health;
  return (
    <div className="row mb-4">
      <div className="col-6 col-md-3">
        <div className="card">
          <div className="card-body">
            <div className="text-secondary small mb-1 d-flex align-items-center gap-1">
              <IconBox aria-hidden="true" size={16} /> Objects
            </div>
            <div className="h3 mb-0">
              {status.objects === null ? "—" : status.objects.toLocaleString("en-US")}
            </div>
          </div>
        </div>
      </div>
      <div className="col-6 col-md-3">
        <div className="card">
          <div className="card-body">
            <div className="text-secondary small mb-1 d-flex align-items-center gap-1">
              <IconStack2 aria-hidden="true" size={16} /> Shards
            </div>
            <div className="h3 mb-0">{status.shards}</div>
            <div className="text-secondary small">Config v{status.shard_map_version}</div>
          </div>
        </div>
      </div>
      <div className="col-6 col-md-3">
        <div className="card">
          <div className="card-body">
            <div className="text-secondary small mb-1 d-flex align-items-center gap-1">
              <IconCrown aria-hidden="true" size={16} /> Leader
            </div>
            <div className="h3 mb-0">{status.config_leader ?? "Not elected"}</div>
            {status.config_leader === null && (
              <div className="text-secondary small">without [raft] or no leader</div>
            )}
          </div>
        </div>
      </div>
      <div className="col-6 col-md-3">
        <div className="card">
          <div className="card-body">
            <div className="text-secondary small mb-1 d-flex align-items-center gap-1">
              <IconRecycle aria-hidden="true" size={16} /> Chunk-GC
            </div>
            {gc === null ? (
              <div className="h3 mb-0 text-secondary">Leader only</div>
            ) : (
              <>
                <span
                  className={`badge ${gc.state === "healthy" ? "bg-success-lt" : "bg-warning-lt"}`}
                >
                  {gc.state}
                </span>
                <div className="text-secondary small mt-1">
                  {gc.last_success_ms === null ? "never" : `last pass ${timeAgo(gc.last_success_ms)}`}
                </div>
              </>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
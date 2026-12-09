import type { StatusResponse } from "./types";

function formatBytes(n: number): string {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${Math.floor(n / 1024)} KiB`;
  return `${(n / (1024 * 1024)).toFixed(1)} MiB`;
}

const STATE_BADGE: Record<StatusResponse["members"][number]["state"], string> = {
  alive: "bg-success-lt",
  suspect: "bg-warning-lt",
  dead: "bg-danger-lt",
};

export function StatusTable({ status }: { status: StatusResponse }) {
  return (
    <>
      <span className={`badge ${status.writable ? "bg-success-lt" : "bg-warning-lt"}`}>
        {status.writable ? "Writing allowed" : "Writing locked"}
      </span>
      <table className="table table-striped">
        <thead>
          <tr>
            <th>Node</th>
            <th>Address</th>
            <th>Status</th>
            <th>Metadata</th>
            <th>Data</th>
          </tr>
        </thead>
        <tbody>
          {status.members.map((m) => (
            <tr key={m.node_id}>
              <td>
                {m.node_id}
                {m.node_id === status.config_leader && (
                  <span className="badge bg-primary-lt ms-1">leader</span>
                )}
              </td>
              <td>{m.addr}</td>
              <td>
                <span className={`badge ${STATE_BADGE[m.state]}`}>{m.state}</span>
              </td>
              <td>{m.metadata_weight / 100}%</td>
              <td>{m.data_weight / 100}%</td>
            </tr>
          ))}
        </tbody>
      </table>
      {status.meta_stats === null ? (
        <p className="text-secondary">Available on the config leader</p>
      ) : (
        <>
          <h3 className="h5 mt-4">Write rates</h3>
          <table className="table table-striped">
            <thead>
              <tr>
                <th>Group</th>
                <th>Size</th>
                <th>Rate</th>
              </tr>
            </thead>
            <tbody>
              {status.meta_stats.map((s) => (
                <tr key={s.group_id}>
                  <td>group {s.group_id}</td>
                  <td>{formatBytes(s.size_bytes)}</td>
                  <td>{s.writes_1s} writes/s</td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}
    </>
  );
}
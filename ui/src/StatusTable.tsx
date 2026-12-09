import type { StatusResponse } from "./types";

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
              <td>{m.node_id}</td>
              <td>{m.addr}</td>
              <td>{m.state}</td>
              <td>{m.metadata_weight / 100}%</td>
              <td>{m.data_weight / 100}%</td>
            </tr>
          ))}
        </tbody>
      </table>
    </>
  );
}

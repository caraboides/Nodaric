import {
  CBadge,
  CTable,
  CTableBody,
  CTableDataCell,
  CTableHead,
  CTableHeaderCell,
  CTableRow,
} from "@coreui/react";
import type { StatusResponse } from "./types";

export function StatusTable({ status }: { status: StatusResponse }) {
  return (
    <>
      <CBadge color={status.writable ? "success" : "warning"}>
        {status.writable ? "Writing allowed" : "Writing locked"}
      </CBadge>
      <CTable striped>
        <CTableHead>
          <CTableRow>
            <CTableHeaderCell>Node</CTableHeaderCell>
            <CTableHeaderCell>Address</CTableHeaderCell>
            <CTableHeaderCell>Status</CTableHeaderCell>
            <CTableHeaderCell>Metadaten</CTableHeaderCell>
            <CTableHeaderCell>Data</CTableHeaderCell>
          </CTableRow>
        </CTableHead>
        <CTableBody>
          {status.members.map((m) => (
            <CTableRow key={m.node_id}>
              <CTableDataCell>{m.node_id}</CTableDataCell>
              <CTableDataCell>{m.addr}</CTableDataCell>
              <CTableDataCell>{m.state}</CTableDataCell>
              <CTableDataCell>{m.metadata_weight / 100}%</CTableDataCell>
              <CTableDataCell>{m.data_weight / 100}%</CTableDataCell>
            </CTableRow>
          ))}
        </CTableBody>
      </CTable>
    </>
  );
}

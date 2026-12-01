export interface MemberInfo {
  node_id: string;
  addr: string;
  state: "alive" | "suspect" | "dead";
  metadata_weight: number;
  data_weight: number;
}

export interface StatusResponse {
  node_id: string;
  cluster_id: string;
  version: string;
  uptime_s: number;
  writable: boolean;
  buckets: number | null;
  objects: number | null;
  members: MemberInfo[];
}

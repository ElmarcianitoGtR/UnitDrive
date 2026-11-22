export interface ClusterStatus {
  cluster_health: 'HEALTHY' | 'DEGRADED' | 'CRITICAL';
  capacity: {
    total_capacity_bytes: number;
    available_capacity_bytes: number;
    used_capacity_bytes: number;
    used_pct: number;
  };
  catalog: {
    total_files: number;
    total_versions: number;
    committed_chunk_replicas: number;
    pending_purges: number;
  };
  nodes: NodeTelemetry[];
}

export interface NodeTelemetry {
  node_id: string;
  hostname: string;
  network_address: string;
  status: 'HEALTHY' | 'DEGRADED' | 'OFFLINE';
  total_disk_bytes: number;
  available_disk_bytes: number;
  used_disk_bytes: number;
  usage_pct: number;
  last_heartbeat_at: string;
  seconds_since_last_heartbeat: number;
  is_active: boolean;
}

export interface FileMetadata {
  file_id: string;
  path: string;
  current_version: number;
  created_at: string;
  updated_at: string;
  versions?: FileVersionMetadata[];
}

export interface FileVersionMetadata {
  version_id: string;
  file_id: string;
  version_number: number;
  file_size_bytes: number;
  total_chunks: number;
  sha256_checksum: string;
  created_at: string;
}

export interface FileSecurityCheck {
  file_id: string;
  virtual_path: string;
  version: number;
  sha256_digest: string;
  total_size_bytes: number;
  public_api_service: string;
  public_api_endpoint: string;
  verification_status: string;
  threat_level: string;
  description: string;
  circl_data?: any;
}

export interface ClusterGeolocation {
  ip: string;
  country: string;
  countryCode: string;
  regionName: string;
  city: string;
  isp: string;
  status: string;
}

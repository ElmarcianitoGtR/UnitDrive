use std::net::SocketAddr;

/// Configuración de ejecución del plano de control (Orquestador).
#[derive(Debug, Clone)]
pub struct OrchestratorConfig {
    /// Dirección IP y puerto para el servidor gRPC del Orquestador.
    pub bind_addr: SocketAddr,
    /// Dirección IP y puerto para el servidor HTTP REST/Upload (Axum).
    pub http_bind_addr: SocketAddr,
    /// Cadena de conexión hacia la base de datos SQLite de metadatos.
    pub database_url: String,
    /// Umbral de inactividad en segundos antes de considerar un nodo OFFLINE.
    pub heartbeat_timeout_secs: i64,
    /// Intervalo en segundos entre cada auditoría del detector de fallos.
    pub failure_check_interval_secs: u64,
    /// Tamaño máximo de cada chunk en bytes (por defecto 64 MB = 67,108,864 bytes).
    pub chunk_size_bytes: usize,
    /// Factor de replicación objetivo para los bloques de datos (por defecto 2).
    pub replication_factor: usize,
    /// Intervalo en segundos entre cada auditoría del reconciliador y auto-recuperación (por defecto 15s).
    pub reconciliation_interval_secs: u64,
    /// Intervalo en segundos entre cada auditoría completa de inventario físico con workers (por defecto 60s).
    pub inventory_audit_interval_secs: u64,
}

impl OrchestratorConfig {
    /// Carga la configuración desde variables de entorno o valores predeterminados.
    pub fn from_env() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let bind_addr_str = std::env::var("DFS_ORCHESTRATOR_BIND_ADDR")
            .unwrap_or_else(|_| "0.0.0.0:50050".to_string());
        let bind_addr: SocketAddr = bind_addr_str.parse()?;

        let http_port = std::env::var("DFS_HTTP_PORT").unwrap_or_else(|_| "3000".to_string());
        let http_bind_addr_str = std::env::var("DFS_HTTP_BIND_ADDR")
            .unwrap_or_else(|_| format!("0.0.0.0:{}", http_port));
        let http_bind_addr: SocketAddr = http_bind_addr_str.parse()?;

        let database_url = std::env::var("DFS_DATABASE_URL")
            .unwrap_or_else(|_| "sqlite://./data/metadata.db?mode=rwc".to_string());

        let heartbeat_timeout_secs = std::env::var("DFS_HEARTBEAT_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(10);

        let failure_check_interval_secs = std::env::var("DFS_FAILURE_CHECK_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(3);

        let chunk_size_bytes = std::env::var("DFS_CHUNK_SIZE_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(64 * 1024 * 1024);

        let replication_factor = std::env::var("DFS_REPLICATION_FACTOR")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2);

        let reconciliation_interval_secs = std::env::var("DFS_RECONCILIATION_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(15);

        let inventory_audit_interval_secs = std::env::var("DFS_INVENTORY_AUDIT_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(60);

        Ok(Self {
            bind_addr,
            http_bind_addr,
            database_url,
            heartbeat_timeout_secs,
            failure_check_interval_secs,
            chunk_size_bytes,
            replication_factor,
            reconciliation_interval_secs,
            inventory_audit_interval_secs,
        })
    }
}

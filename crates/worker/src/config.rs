use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use uuid::Uuid;

/// Configuración de ejecución del nodo Worker.
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// Directorio raíz donde se almacenan los bloques físicos.
    pub storage_dir: PathBuf,
    /// Dirección IP y puerto para el servidor gRPC local.
    pub bind_addr: SocketAddr,
    /// Dirección y puerto anunciados al orquestador (IP accesible en LAN / WAN).
    pub advertised_address: String,
    /// URL del servicio gRPC del Orquestador.
    pub orchestrator_url: String,
    /// Identificador único inmutable (UUID v4) del worker.
    pub node_id: String,
}

impl WorkerConfig {
    /// Carga la configuración desde variables de entorno o valores predeterminados.
    pub async fn from_env() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let storage_dir = std::env::var("DFS_STORAGE_DIR")
            .unwrap_or_else(|_| "./storage".to_string());
        let storage_path = PathBuf::from(storage_dir);

        tokio::fs::create_dir_all(&storage_path).await?;

        let bind_addr_str = std::env::var("DFS_BIND_ADDR")
            .unwrap_or_else(|_| "0.0.0.0:50051".to_string());
        let bind_addr: SocketAddr = bind_addr_str.parse()?;

        let advertised_address = std::env::var("DFS_ADVERTISED_ADDR").unwrap_or_else(|_| {
            if bind_addr.ip().is_unspecified() {
                format!("127.0.0.1:{}", bind_addr.port())
            } else {
                bind_addr.to_string()
            }
        });

        let orchestrator_url = std::env::var("DFS_ORCHESTRATOR_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:50050".to_string());

        let node_id = Self::load_or_create_node_id(&storage_path).await?;

        Ok(Self {
            storage_dir: storage_path,
            bind_addr,
            advertised_address,
            orchestrator_url,
            node_id,
        })
    }

    /// Persiste o lee el UUID v4 del nodo en disco para garantizar identidad inmutable.
    async fn load_or_create_node_id(storage_path: &Path) -> Result<String, std::io::Error> {
        let node_id_file = std::env::var("DFS_NODE_ID_FILE")
            .map(PathBuf::from)
            .unwrap_or_else(|_| storage_path.join(".node_id"));

        if node_id_file.exists() {
            let content = tokio::fs::read_to_string(&node_id_file).await?;
            let trimmed = content.trim();
            if !trimmed.is_empty() {
                return Ok(trimmed.to_string());
            }
        }

        let new_id = Uuid::new_v4().to_string();
        tokio::fs::write(&node_id_file, new_id.as_bytes()).await?;
        Ok(new_id)
    }
}

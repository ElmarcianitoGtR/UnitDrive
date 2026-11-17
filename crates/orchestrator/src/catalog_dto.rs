use serde::{Deserialize, Serialize};

/// Información consolidada de un archivo y sus versiones para la interfaz web.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileCatalogItem {
    pub file_id: String,
    pub virtual_path: String,
    pub current_version: u32,
    pub created_at: String,
    pub total_size_bytes: u64,
    pub total_versions: u32,
    pub versions: Vec<FileVersionItem>,
}

/// Información detallada de una versión específica.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileVersionItem {
    pub version_number: u32,
    pub total_size_bytes: u64,
    pub sha256_digest: String,
    pub created_at: String,
    pub replicas_count: u32,
}

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use tracing::debug;

use crate::db::{NodeRecord, NodeRepository};

/// Alias para información del nodo retornado por el planificador de colocación.
pub type NodeInfo = NodeRecord;

/// Errores posibles durante la selección y colocación de réplicas en nodos.
#[derive(Debug)]
pub enum PlacementError {
    InsufficientHealthyNodes {
        requested: usize,
        available: usize,
        reason: String,
    },
    InvalidReplicationFactor,
    Database(sqlx::Error),
}

impl fmt::Display for PlacementError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InsufficientHealthyNodes {
                requested,
                available,
                reason,
            } => {
                write!(
                    f,
                    "Nodos sanos insuficientes: solicitados={}, disponibles={} ({})",
                    requested, available, reason
                )
            }
            Self::InvalidReplicationFactor => {
                write!(f, "El factor de replicación debe ser mayor a cero")
            }
            Self::Database(err) => write!(f, "Error de base de datos durante colocación: {}", err),
        }
    }
}

impl std::error::Error for PlacementError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(err) => Some(err),
            _ => None,
        }
    }
}

impl From<sqlx::Error> for PlacementError {
    fn from(err: sqlx::Error) -> Self {
        Self::Database(err)
    }
}

/// Motor de colocación de bloques (Chunk Placement Engine).
/// Responsable de seleccionar los mejores nodos para distribuir y replicar fragmentos de datos.
pub struct PlacementEngine {
    node_repo: Arc<NodeRepository>,
    heartbeat_timeout_secs: i64,
    enforce_host_diversity: bool,
    min_free_disk_margin_pct: f64,
}

impl PlacementEngine {
    pub fn new(node_repo: Arc<NodeRepository>) -> Self {
        Self {
            node_repo,
            heartbeat_timeout_secs: 10,
            enforce_host_diversity: true,
            min_free_disk_margin_pct: 0.05,
        }
    }

    /// Permite configurar los parámetros operativos del motor de colocación.
    pub fn with_options(
        mut self,
        heartbeat_timeout_secs: i64,
        enforce_host_diversity: bool,
        min_free_disk_margin_pct: f64,
    ) -> Self {
        self.heartbeat_timeout_secs = heartbeat_timeout_secs;
        self.enforce_host_diversity = enforce_host_diversity;
        self.min_free_disk_margin_pct = min_free_disk_margin_pct;
        self
    }

    /// Selecciona los mejores $R$ nodos candidatos para alojar las réplicas de un bloque.
    ///
    /// Algoritmo:
    /// 1. Filtra nodos en estado HEALTHY activos dentro del umbral de heartbeat.
    /// 2. Excluye explícitamente los nodos indicados en `exclude_node_ids`.
    /// 3. Valida que el espacio libre sea suficiente para el chunk más el margen de seguridad (5%).
    /// 4. Ordena por mayor proporción de espacio disponible relativo (`available / total`).
    ///    En caso de empate, desempata por mayor capacidad libre absoluta.
    /// 5. Aplica anti-afinidad de host para evitar replicar en una misma máquina física.
    pub async fn select_nodes_for_chunk(
        &self,
        replication_factor: usize,
        chunk_size_bytes: u64,
        exclude_node_ids: &[String],
    ) -> Result<Vec<NodeInfo>, PlacementError> {
        if replication_factor == 0 {
            return Err(PlacementError::InvalidReplicationFactor);
        }

        // 1. Obtener nodos sanos activos dentro de la ventana de vida
        let active_nodes = self
            .node_repo
            .get_active_nodes(self.heartbeat_timeout_secs)
            .await?;

        let exclude_set: HashSet<&str> = exclude_node_ids.iter().map(|s| s.as_str()).collect();

        // 2. Filtrar por capacidad suficiente y margen de seguridad
        let mut candidates: Vec<NodeInfo> = active_nodes
            .into_iter()
            .filter(|node| {
                if exclude_set.contains(node.node_id.as_str()) {
                    return false;
                }

                if node.total_disk_bytes <= 0 || node.available_disk_bytes <= 0 {
                    return false;
                }

                let available = node.available_disk_bytes as u64;
                if available < chunk_size_bytes {
                    return false;
                }

                // Margen de seguridad: espacio libre remanente post-escritura >= margen configurado (5%)
                let remaining = available.saturating_sub(chunk_size_bytes);
                let remaining_pct = (remaining as f64) / (node.total_disk_bytes as f64);
                remaining_pct >= self.min_free_disk_margin_pct
            })
            .collect();

        // 3. Ordenar por menor ratio de ocupación (mayor ratio de espacio libre disponible)
        candidates.sort_by(|a, b| {
            let ratio_a = (a.available_disk_bytes as f64) / (a.total_disk_bytes as f64);
            let ratio_b = (b.available_disk_bytes as f64) / (b.total_disk_bytes as f64);

            ratio_b
                .partial_cmp(&ratio_a)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| b.available_disk_bytes.cmp(&a.available_disk_bytes))
        });

        // 4. Selección con política de anti-afinidad y diversidad de hosts
        let mut selected = Vec::with_capacity(replication_factor);
        let mut seen_hosts: HashSet<String> = HashSet::new();

        for candidate in candidates {
            if selected.len() >= replication_factor {
                break;
            }

            if self.enforce_host_diversity {
                let host = Self::extract_host(&candidate.network_address);
                if seen_hosts.contains(host) {
                    debug!(
                        node_id = %candidate.node_id,
                        host = %host,
                        "Nodo descartado por colisión de anti-afinidad de host"
                    );
                    continue;
                }
                seen_hosts.insert(host.to_string());
            }

            selected.push(candidate);
        }

        // 5. Verificar si se satisfizo la cuota solicitada
        if selected.len() < replication_factor {
            return Err(PlacementError::InsufficientHealthyNodes {
                requested: replication_factor,
                available: selected.len(),
                reason: format!(
                    "Solo {} nodo(s) cumplieron las restricciones de salud, capacidad y diversidad de hosts",
                    selected.len()
                ),
            });
        }

        Ok(selected)
    }

    /// Extrae la porción de host (IP o nombre de dominio) de una dirección `IP:PORT`.
    fn extract_host(address: &str) -> &str {
        if let Some(rest) = address.strip_prefix('[') {
            if let Some(idx) = rest.find(']') {
                return &rest[..idx];
            }
        }
        address.split(':').next().unwrap_or(address)
    }
}

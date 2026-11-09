use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use common::{
    orchestrator_service_server::OrchestratorService,
    HeartbeatRequest, HeartbeatResponse, NodeStatus,
};
use tonic::{Request, Response, Status};
use tracing::{debug, error, info, warn};

use crate::db::NodeRepository;
use crate::reconciliation::ReconciliationEngine;

/// Implementación del servicio gRPC `OrchestratorService` del plano de control.
pub struct OrchestratorServiceImpl {
    node_repo: Arc<NodeRepository>,
    reconciliation_engine: Option<Arc<ReconciliationEngine>>,
}

impl OrchestratorServiceImpl {
    pub fn new(node_repo: Arc<NodeRepository>) -> Self {
        Self {
            node_repo,
            reconciliation_engine: None,
        }
    }

    /// Asocia el motor de reconciliación para desencadenar auditorías automáticas de inventario.
    pub fn with_reconciliation_engine(mut self, engine: Arc<ReconciliationEngine>) -> Self {
        self.reconciliation_engine = Some(engine);
        self
    }

    pub fn node_repository(&self) -> &Arc<NodeRepository> {
        &self.node_repo
    }
}

#[tonic::async_trait]
impl OrchestratorService for OrchestratorServiceImpl {
    /// Procesa el pulso periódico recibido desde un nodo worker y persiste su estado en SQLite.
    async fn send_heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let req = request.into_inner();

        let status_str = match NodeStatus::try_from(req.status) {
            Ok(NodeStatus::Healthy) => "HEALTHY",
            Ok(NodeStatus::Degraded) => "DEGRADED",
            Ok(NodeStatus::Draining) => "DRAINING",
            _ => "HEALTHY",
        };

        let network_address = if req.advertised_address.is_empty() {
            "unknown".to_string()
        } else {
            req.advertised_address
        };

        let hostname = "worker-host";

        // Comprobar estado anterior para detectar transición de reconexión (OFFLINE -> HEALTHY)
        let previous_node = self.node_repo.get_node(&req.node_id).await.ok().flatten();
        let was_offline = previous_node
            .as_ref()
            .map(|n| n.status == "OFFLINE")
            .unwrap_or(false);

        // Registrar o refrescar la presencia del worker en el catálogo de metadatos
        if let Err(e) = self
            .node_repo
            .upsert_node_heartbeat(
                &req.node_id,
                hostname,
                &network_address,
                req.total_disk_bytes as i64,
                req.available_disk_bytes as i64,
                status_str,
            )
            .await
        {
            error!(
                node_id = %req.node_id,
                error = %e,
                "Error al persistir heartbeat en el catálogo de metadatos"
            );
            return Err(Status::internal(format!("Fallo de base de datos: {}", e)));
        }

        let is_reconnecting = was_offline && status_str == "HEALTHY";
        if is_reconnecting {
            info!(
                node_id = %req.node_id,
                "Worker transicionó de OFFLINE a HEALTHY; desencadenando auditoría de inventario físico inmediata"
            );
            if let Some(engine) = &self.reconciliation_engine {
                let engine_clone = engine.clone();
                let nid = req.node_id.clone();
                tokio::spawn(async move {
                    if let Err(e) = engine_clone.audit_node_by_id(&nid).await {
                        warn!(
                            node_id = %nid,
                            "Fallo en auditoría de inventario tras reconexión: {}", e
                        );
                    }
                });
            }
        }

        debug!(
            node_id = %req.node_id,
            address = %network_address,
            status = %status_str,
            reconnecting = is_reconnecting,
            "Heartbeat procesado y persistido correctamente"
        );

        let server_time_epoch_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        Ok(Response::new(HeartbeatResponse {
            acknowledged: true,
            server_time_epoch_ms,
            trigger_full_sync: is_reconnecting,
        }))
    }
}

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use common::{
    orchestrator_service_client::OrchestratorServiceClient,
    HeartbeatRequest, NodeStatus,
};
use sysinfo::System;
use tokio::sync::watch;
use tokio::time::sleep;
use tracing::{debug, info, warn};

use crate::config::WorkerConfig;
use crate::storage::StorageEngine;

/// Servicio en segundo plano para envío periódico de latidos (Heartbeat) y telemetría
/// desde el Worker hacia el Orquestador con soporte de reconexión y backoff exponencial.
pub struct HeartbeatService {
    config: WorkerConfig,
    storage: Arc<StorageEngine>,
    nominal_interval: Duration,
    initial_backoff: Duration,
    max_backoff: Duration,
}

impl HeartbeatService {
    pub fn new(config: WorkerConfig, storage: Arc<StorageEngine>) -> Self {
        Self {
            config,
            storage,
            nominal_interval: Duration::from_secs(3),
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
        }
    }

    /// Permite personalizar intervalos para pruebas unitarias y de estrés.
    pub fn with_intervals(
        mut self,
        nominal_interval: Duration,
        initial_backoff: Duration,
        max_backoff: Duration,
    ) -> Self {
        self.nominal_interval = nominal_interval;
        self.initial_backoff = initial_backoff;
        self.max_backoff = max_backoff;
        self
    }

    /// Recolecta la telemetría viva de hardware y almacenamiento del nodo.
    pub async fn collect_telemetry(&self, system: &mut System) -> HeartbeatRequest {
        system.refresh_cpu_usage();
        let cpu_usage_pct = system.global_cpu_usage();

        let (total_disk_bytes, available_disk_bytes) = self.storage.get_disk_telemetry();

        // Si el espacio libre cae por debajo del 5%, el estado se reporta como DEGRADED
        let status = if total_disk_bytes > 0
            && (available_disk_bytes as f64 / total_disk_bytes as f64) < 0.05
        {
            NodeStatus::Degraded
        } else {
            NodeStatus::Healthy
        };

        let stored_chunks_count = self.storage.count_stored_chunks().await;

        let timestamp_epoch_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        HeartbeatRequest {
            node_id: self.config.node_id.clone(),
            status: status as i32,
            total_disk_bytes,
            available_disk_bytes,
            stored_chunks_count,
            cpu_usage_pct,
            timestamp_epoch_ms,
            advertised_address: self.config.advertised_address.clone(),
        }
    }

    /// Ejecuta el bucle de heartbeat en segundo plano con reconexión automática y backoff.
    pub async fn start(self, mut shutdown_rx: watch::Receiver<bool>) {
        info!(
            orchestrator_url = %self.config.orchestrator_url,
            nominal_secs = self.nominal_interval.as_secs(),
            "Iniciando tarea de fondo de Heartbeat hacia el Orquestador"
        );

        let mut system = System::new();
        // Inicializar lectura de CPU (requiere una primera muestra)
        system.refresh_cpu_usage();

        let mut current_backoff = self.initial_backoff;
        let mut client: Option<OrchestratorServiceClient<tonic::transport::Channel>> = None;

        while !*shutdown_rx.borrow() {
            // 1. Recolectar telemetría viva
            let request = self.collect_telemetry(&mut system).await;

            // 2. Conectar al Orquestador si el cliente no está instanciado
            if client.is_none() {
                match OrchestratorServiceClient::connect(self.config.orchestrator_url.clone()).await {
                    Ok(c) => client = Some(c),
                    Err(e) => {
                        warn!(
                            url = %self.config.orchestrator_url,
                            backoff_secs = current_backoff.as_secs_f32(),
                            error = %e,
                            "No se pudo conectar con el orquestador; reintentando con backoff"
                        );
                        tokio::select! {
                            _ = sleep(current_backoff) => {
                                current_backoff = (current_backoff * 2).min(self.max_backoff);
                                continue;
                            }
                            _ = shutdown_rx.changed() => break,
                        }
                    }
                }
            }

            // 3. Despachar pulso gRPC
            let send_result = if let Some(ref mut c) = client {
                c.send_heartbeat(tonic::Request::new(request.clone())).await
            } else {
                continue;
            };

            match send_result {
                Ok(resp) => {
                    let response = resp.into_inner();
                    debug!(
                        acknowledged = response.acknowledged,
                        server_time = response.server_time_epoch_ms,
                        "Heartbeat aceptado por el orquestador"
                    );

                    // Conexión exitosa: restaurar backoff a cadencia mínima inicial
                    current_backoff = self.initial_backoff;

                    tokio::select! {
                        _ = sleep(self.nominal_interval) => {}
                        _ = shutdown_rx.changed() => break,
                    }
                }
                Err(status) => {
                    warn!(
                        url = %self.config.orchestrator_url,
                        error = %status,
                        backoff_secs = current_backoff.as_secs_f32(),
                        "Fallo en llamada gRPC de Heartbeat; invalidando cliente y aplicando backoff"
                    );
                    // Invalidar cliente para forzar reconexión limpia en el siguiente intento
                    client = None;

                    tokio::select! {
                        _ = sleep(current_backoff) => {
                            current_backoff = (current_backoff * 2).min(self.max_backoff);
                        }
                        _ = shutdown_rx.changed() => break,
                    }
                }
            }
        }

        info!("Servicio de Heartbeat finalizado.");
    }

    /// Lanza la tarea de heartbeat en background en el runtime de Tokio
    /// y retorna el transmisor para solicitar su apagado limpio.
    pub fn spawn(self) -> watch::Sender<bool> {
        let (tx, rx) = watch::channel(false);
        tokio::spawn(async move {
            self.start(rx).await;
        });
        tx
    }
}

use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{interval, MissedTickBehavior};
use tracing::{debug, error, info, warn};

use crate::db::NodeRepository;

/// Detector de fallos que audita periódicamente la tabla `nodes` para detectar workers caídos.
pub struct FailureDetector {
    node_repo: Arc<NodeRepository>,
    timeout_secs: i64,
    check_interval: Duration,
}

impl FailureDetector {
    pub fn new(node_repo: Arc<NodeRepository>, timeout_secs: i64) -> Self {
        Self {
            node_repo,
            timeout_secs,
            check_interval: Duration::from_secs(3),
        }
    }

    /// Permite personalizar el intervalo de verificación para pruebas unitarias.
    pub fn with_check_interval(mut self, check_interval: Duration) -> Self {
        self.check_interval = check_interval;
        self
    }

    /// Ejecuta una pasada de auditoría: identifica nodos expirados, registra la alerta
    /// con `tracing::warn!` y actualiza su estado en SQLite a `OFFLINE`.
    pub async fn tick(&self) -> Result<u64, sqlx::Error> {
        let expired = self.node_repo.find_expired_nodes(self.timeout_secs).await?;

        for node in &expired {
            warn!(
                node_id = %node.node_id,
                network_address = %node.network_address,
                last_seen = %node.last_heartbeat_at,
                timeout_secs = self.timeout_secs,
                "Nodo worker declarado OFFLINE por inactividad prolongada de heartbeat"
            );
        }

        let marked_count = self.node_repo.mark_offline_nodes(self.timeout_secs).await?;
        if marked_count > 0 {
            info!(
                marked_offline = marked_count,
                "Auditoría completada: nodos marcados como OFFLINE"
            );
        } else {
            debug!("Auditoría del detector de fallos: 0 nodos caídos");
        }

        Ok(marked_count)
    }

    /// Inicia el bucle continuo del detector de fallos con soporte para apagado limpio.
    pub async fn start(self, mut shutdown_rx: watch::Receiver<bool>) {
        info!(
            interval_secs = self.check_interval.as_secs_f32(),
            timeout_secs = self.timeout_secs,
            "Iniciando detector de fallos del clúster"
        );

        let mut timer = interval(self.check_interval);
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = timer.tick() => {
                    if let Err(e) = self.tick().await {
                        error!("Fallo en ciclo de auditoría del detector de fallos: {}", e);
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }

        info!("Detector de fallos finalizado.");
    }

    /// Lanza la tarea en segundo plano con `tokio::spawn` y retorna el transmisor de shutdown.
    pub fn spawn(self) -> watch::Sender<bool> {
        let (tx, rx) = watch::channel(false);
        tokio::spawn(async move {
            self.start(rx).await;
        });
        tx
    }
}

use std::sync::Arc;
use common::worker_service_server::WorkerServiceServer;
use tonic::transport::Server;
use tracing::info;
use worker::{HeartbeatService, StorageEngine, WorkerConfig, WorkerServiceImpl};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Inicializar tracing con soporte para variable de entorno RUST_LOG
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,worker=debug".into()),
        )
        .init();

    let config = WorkerConfig::from_env().await?;
    info!(
        node_id = %config.node_id,
        storage_dir = ?config.storage_dir,
        bind_addr = %config.bind_addr,
        advertised_address = %config.advertised_address,
        orchestrator_url = %config.orchestrator_url,
        "Iniciando DFS Worker Daemon"
    );

    let storage = Arc::new(StorageEngine::new(&config.storage_dir));

    // Lanzar tarea de fondo para Heartbeat hacia el Orquestador (no bloqueante)
    let heartbeat = HeartbeatService::new(config.clone(), storage.clone());
    let _shutdown_hb = heartbeat.spawn();

    let service = WorkerServiceImpl::new(storage, config.node_id);

    info!(addr = %config.bind_addr, "Servidor gRPC Worker escuchando");
    Server::builder()
        .add_service(WorkerServiceServer::new(service))
        .serve(config.bind_addr)
        .await?;

    Ok(())
}

use std::sync::Arc;
use std::time::Duration;
use common::orchestrator_service_server::OrchestratorServiceServer;
use orchestrator::{
    create_http_router, init_db_pool, AppState, ClusterService, DeletePipeline, DownloadPipeline,
    FailureDetector, NodeRepository, OrchestratorConfig, OrchestratorServiceImpl, PlacementEngine,
    ReconciliationEngine, UploadPipeline,
};
use tonic::transport::Server;
use tracing::info;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,orchestrator=debug".into()),
        )
        .init();

    let config = OrchestratorConfig::from_env()?;
    info!(
        grpc_bind = %config.bind_addr,
        http_bind = %config.http_bind_addr,
        database_url = %config.database_url,
        heartbeat_timeout = config.heartbeat_timeout_secs,
        failure_check_interval = config.failure_check_interval_secs,
        chunk_size_bytes = config.chunk_size_bytes,
        replication_factor = config.replication_factor,
        "Iniciando DFS Orchestrator (Plano de Control)"
    );

    let pool = init_db_pool(Some(&config.database_url)).await?;
    let node_repo = Arc::new(NodeRepository::new(pool.clone()));

    // 1. Lanzar detector de fallos desacoplado en background
    let detector = FailureDetector::new(node_repo.clone(), config.heartbeat_timeout_secs);
    let _shutdown_detector = detector.spawn();

    // 2. Inicializar motor de colocación y pipeline de subida
    let placement = Arc::new(
        PlacementEngine::new(node_repo.clone())
            .with_options(config.heartbeat_timeout_secs, true, 0.05),
    );
    let upload_pipeline = Arc::new(UploadPipeline::with_config(
        pool.clone(),
        placement.clone(),
        config.replication_factor,
        config.chunk_size_bytes,
    ));
    let download_pipeline = Arc::new(DownloadPipeline::new(pool.clone()));
    let delete_pipeline = Arc::new(DeletePipeline::new(pool.clone()));
    let cluster_service = Arc::new(ClusterService::new(
        pool.clone(),
        config.replication_factor,
        config.heartbeat_timeout_secs,
    ));
    // 3. Inicializar y lanzar motor de reconciliación (Self-Healing) en background
    let reconciliation_engine = Arc::new(
        ReconciliationEngine::new(
            pool.clone(),
            placement.clone(),
            config.replication_factor,
        )
        .with_interval(Duration::from_secs(config.reconciliation_interval_secs))
        .with_inventory_audit_interval(Duration::from_secs(config.inventory_audit_interval_secs)),
    );
    let _shutdown_reconciliation = (*reconciliation_engine).clone().spawn();

    let app_state = AppState::new(
        upload_pipeline,
        download_pipeline,
        delete_pipeline,
        cluster_service,
    )
    .with_reconciliation(reconciliation_engine.clone());

    // 4. Lanzar servidor HTTP REST (Axum) en background
    let http_router = create_http_router(app_state);
    let http_listener = tokio::net::TcpListener::bind(config.http_bind_addr).await?;
    info!(addr = %config.http_bind_addr, "Servidor HTTP REST del Orquestador escuchando");
    tokio::spawn(async move {
        if let Err(e) = axum::serve(http_listener, http_router).await {
            tracing::error!("Fallo en servidor HTTP del Orquestador: {}", e);
        }
    });

    // 5. Lanzar servidor gRPC Tonic con enlace al motor de reconciliación
    let grpc_service = OrchestratorServiceImpl::new(node_repo)
        .with_reconciliation_engine(reconciliation_engine);
    info!(addr = %config.bind_addr, "Servidor gRPC del Orquestador escuchando");
    Server::builder()
        .add_service(OrchestratorServiceServer::new(grpc_service))
        .serve(config.bind_addr)
        .await?;

    Ok(())
}

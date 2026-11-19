pub mod handlers;

use std::sync::Arc;
use axum::{
    extract::DefaultBodyLimit,
    routing::{delete, get, post},
    Router,
};
use crate::cluster::ClusterService;
use crate::delete::DeletePipeline;
use crate::download::DownloadPipeline;
use crate::reconciliation::ReconciliationEngine;
use crate::upload::UploadPipeline;

/// Estado compartido del servidor HTTP Axum.
#[derive(Clone)]
pub struct AppState {
    pub upload: Arc<UploadPipeline>,
    pub download: Arc<DownloadPipeline>,
    pub delete: Arc<DeletePipeline>,
    pub cluster: Arc<ClusterService>,
    pub reconciliation: Option<Arc<ReconciliationEngine>>,
}

impl AppState {
    pub fn new(
        upload: Arc<UploadPipeline>,
        download: Arc<DownloadPipeline>,
        delete: Arc<DeletePipeline>,
        cluster: Arc<ClusterService>,
    ) -> Self {
        Self {
            upload,
            download,
            delete,
            cluster,
            reconciliation: None,
        }
    }

    pub fn with_reconciliation(mut self, reconciliation: Arc<ReconciliationEngine>) -> Self {
        self.reconciliation = Some(reconciliation);
        self
    }
}

/// Construye el enrutador HTTP de la API REST del Orquestador.
pub fn create_http_router(state: AppState) -> Router {
    Router::new()
        .route("/api/v1/cluster/status", get(handlers::cluster_status_handler))
        .route(
            "/api/v1/cluster/nodes/{node_id}/retire",
            post(handlers::retire_node_handler),
        )
        .route(
            "/api/v1/cluster/nodes/{node_id}/sync",
            post(handlers::sync_node_handler),
        )
        .route(
            "/api/v1/cluster/nodes/{node_id}",
            delete(handlers::delete_node_handler),
        )
        .route(
            "/api/v1/files",
            get(handlers::list_files_handler)
                .delete(handlers::delete_file_query_handler)
                .patch(handlers::update_file_query_handler),
        )
        .route("/api/v1/files/upload", post(handlers::upload_file_handler))
        .route(
            "/api/v1/files/download",
            get(handlers::download_file_query_handler),
        )
        .route(
            "/api/v1/files/{file_id}/download",
            get(handlers::download_file_path_handler),
        )
        .route(
            "/api/v1/files/{file_id}/security",
            get(handlers::file_security_check_handler),
        )
        .route(
            "/api/v1/files/{file_id}",
            delete(handlers::delete_file_path_handler)
                .patch(handlers::update_file_path_handler),
        )
        .layer(DefaultBodyLimit::disable())
        .with_state(state)
}

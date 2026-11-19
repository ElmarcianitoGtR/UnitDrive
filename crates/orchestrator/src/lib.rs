//! Crate orchestrator: Servidor central del plano de control para DFS-Rust.

pub mod catalog_dto;
pub mod cluster;
pub mod config;
pub mod db;
pub mod delete;
pub mod download;
pub mod failure_detector;
pub mod grpc;
pub mod http;
pub mod placement;
pub mod reconciliation;
pub mod upload;

pub use cluster::{
    CatalogMetrics, ClusterCapacity, ClusterHealth, ClusterService, ClusterStatusResponse,
    NodeTelemetry,
};
pub use config::OrchestratorConfig;
pub use db::{init_db_pool, NodeRecord, NodeRepository};
pub use delete::{DeleteError, DeletePipeline, DeleteResult};
pub use download::{DownloadError, DownloadMetadata, DownloadPipeline, FileIdentifier};
pub use failure_detector::FailureDetector;
pub use grpc::OrchestratorServiceImpl;
pub use http::{create_http_router, AppState};
pub use placement::{NodeInfo, PlacementEngine, PlacementError};
pub use reconciliation::{AuditReport, ReconciliationEngine, ReconciliationError, ReconciliationSummary};
pub use upload::{UploadError, UploadPipeline, UploadResult};

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use common::worker_service_client::WorkerServiceClient;
use common::{
    retrieve_chunk_response, store_chunk_request, ChunkMetadata, DeleteChunkRequest,
    ListStoredChunksRequest, RetrieveChunkRequest, StoreChunkRequest,
};
use sha2::{Digest, Sha256};
use sqlx::SqlitePool;
use tokio::sync::{watch, Mutex};
use tokio::time::{interval, MissedTickBehavior};
use tokio_stream::wrappers::ReceiverStream;
use tracing::{error, info, warn};

use crate::db::NodeRecord;
use crate::placement::{PlacementEngine, PlacementError};

/// Resumen de auditoría de inventario físico ejecutada contra un worker.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct AuditReport {
    pub node_id: String,
    pub total_reported_chunks: usize,
    pub orphan_chunks_purged: usize,
    pub missing_replicas_removed: usize,
    pub corrupted_replicas_removed: usize,
}

/// Errores posibles durante la reconciliación y auditoría de inventario.
#[derive(Debug)]
pub enum ReconciliationError {
    Sql(sqlx::Error),
    Grpc(String),
}

impl fmt::Display for ReconciliationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql(e) => write!(f, "Error en base de datos: {}", e),
            Self::Grpc(e) => write!(f, "Error en comunicación gRPC: {}", e),
        }
    }
}

impl std::error::Error for ReconciliationError {}

impl From<sqlx::Error> for ReconciliationError {
    fn from(e: sqlx::Error) -> Self {
        Self::Sql(e)
    }
}

/// Resumen de operaciones ejecutadas durante un ciclo del motor de reconciliación.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ReconciliationSummary {
    /// Cantidad de bloques sub-replicados detectados.
    pub sub_replicated_chunks_detected: usize,
    /// Cantidad de nuevas réplicas creadas y confirmadas exitosamente.
    pub replicated_chunks: usize,
    /// Cantidad de purgas diferidas ejecutadas y removidas de `pending_purges`.
    pub drained_purges: usize,
    /// Cantidad de nodos auditados en su inventario físico durante este ciclo.
    pub nodes_audited: usize,
    /// Cantidad de bloques huérfanos purgados físicamente de los workers.
    pub orphan_chunks_purged: usize,
    /// Cantidad de réplicas corruptas o ausentes descartadas del catálogo.
    pub corrupted_or_missing_removed: usize,
}

/// Motor de auditoría y auto-recuperación (Self-Healing / Re-Replication Engine).
///
/// Responsabilidades:
/// 1. Auditar inventarios físicos con `ListStoredChunks` para detectar bloques huérfanos, faltantes o corruptos.
/// 2. Purgar bloques huérfanos con `DeleteChunk` y descartar réplicas corruptas/ausentes de `chunk_replicas`.
/// 3. Detectar chunks de archivos vivos con menos réplicas sanas que `replication_factor`.
/// 4. Recuperar el chunk desde un worker donante sano y transmitirlo a un nuevo worker
///    seleccionado por el `PlacementEngine` mediante copia en puente a través del orquestador.
/// 5. Registrar la nueva réplica en `chunk_replicas` con estado `COMMITTED`.
/// 6. Drenar la cola `pending_purges` para nodos que hayan regresado a estado `HEALTHY`.
#[derive(Clone)]
pub struct ReconciliationEngine {
    pool: SqlitePool,
    placement_engine: Arc<PlacementEngine>,
    replication_factor: usize,
    interval: Duration,
    inventory_audit_interval: Duration,
    last_inventory_audit: Arc<Mutex<Option<std::time::Instant>>>,
}

impl ReconciliationEngine {
    pub fn new(
        pool: SqlitePool,
        placement_engine: Arc<PlacementEngine>,
        replication_factor: usize,
    ) -> Self {
        Self {
            pool,
            placement_engine,
            replication_factor,
            interval: Duration::from_secs(15),
            inventory_audit_interval: Duration::from_secs(60),
            last_inventory_audit: Arc::new(Mutex::new(None)),
        }
    }

    /// Permite personalizar el intervalo de ejecución periódica del reconciliador.
    pub fn with_interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Permite personalizar el intervalo de auditoría completa de inventario.
    pub fn with_inventory_audit_interval(mut self, interval: Duration) -> Self {
        self.inventory_audit_interval = interval;
        self
    }

    /// Ejecuta un ciclo completo de auditoría y reconciliación:
    /// 1. Auditoría periódica de inventario si ha transcurrido `inventory_audit_interval`.
    /// 2. Auto-recuperación de chunks sub-replicados (Self-Healing).
    /// 3. Drenado de purgas diferidas en `pending_purges`.
    pub async fn tick(&self) -> Result<ReconciliationSummary, ReconciliationError> {
        self.tick_internal(false).await
    }

    /// Ejecuta un ciclo forzando la auditoría de inventario sobre todos los nodos sanos.
    pub async fn tick_with_inventory_audit(
        &self,
    ) -> Result<ReconciliationSummary, ReconciliationError> {
        self.tick_internal(true).await
    }

    async fn tick_internal(
        &self,
        force_inventory_audit: bool,
    ) -> Result<ReconciliationSummary, ReconciliationError> {
        let mut summary = ReconciliationSummary::default();

        // 1. Auditoría de inventario con workers sanos
        let should_audit = if force_inventory_audit {
            true
        } else {
            let mut last = self.last_inventory_audit.lock().await;
            match *last {
                Some(inst) if inst.elapsed() < self.inventory_audit_interval => false,
                _ => {
                    *last = Some(std::time::Instant::now());
                    true
                }
            }
        };

        if should_audit {
            let reports = self.audit_all_healthy_nodes().await?;
            summary.nodes_audited = reports.len();
            for r in reports {
                summary.orphan_chunks_purged += r.orphan_chunks_purged;
                summary.corrupted_or_missing_removed +=
                    r.corrupted_replicas_removed + r.missing_replicas_removed;
            }
        }

        // 2. Self-Healing de Sub-Replicación (incluye bloques saneados en el paso 1)
        self.heal_sub_replicated_chunks(&mut summary).await?;

        // 3. Drenado de Purgas Pendientes (pending_purges)
        self.drain_pending_purges(&mut summary).await?;

        Ok(summary)
    }

    /// Audita el inventario físico de todos los nodos en estado HEALTHY.
    pub async fn audit_all_healthy_nodes(&self) -> Result<Vec<AuditReport>, ReconciliationError> {
        let nodes = sqlx::query_as::<_, NodeRecord>(
            r#"
            SELECT node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at, created_at
            FROM nodes
            WHERE status = 'HEALTHY';
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        let mut reports = Vec::new();
        for node in nodes {
            match self.audit_worker_inventory(&node).await {
                Ok(rep) => reports.push(rep),
                Err(e) => {
                    warn!(
                        node_id = %node.node_id,
                        addr = %node.network_address,
                        "Fallo al auditar inventario de worker: {}", e
                    );
                }
            }
        }

        Ok(reports)
    }

    /// Dispara la auditoría de inventario sobre un nodo específico por su UUID.
    pub async fn audit_node_by_id(&self, node_id: &str) -> Result<AuditReport, ReconciliationError> {
        let node = sqlx::query_as::<_, NodeRecord>(
            r#"
            SELECT node_id, hostname, network_address, total_disk_bytes, available_disk_bytes, status, last_heartbeat_at, created_at
            FROM nodes
            WHERE node_id = ?1;
            "#,
        )
        .bind(node_id)
        .fetch_optional(&self.pool)
        .await?;

        match node {
            Some(n) => self.audit_worker_inventory(&n).await,
            None => Err(ReconciliationError::Grpc(format!(
                "Nodo {} no encontrado en base de datos",
                node_id
            ))),
        }
    }

    /// Sincroniza un nodo de almacenamiento: audita su inventario físico en disco,
    /// remedia inconsistencias y desencadena inmediatamente la auto-recuperación de réplicas.
    pub async fn sync_node_by_id(&self, node_id: &str) -> Result<AuditReport, ReconciliationError> {
        let report = self.audit_node_by_id(node_id).await?;
        let mut summary = ReconciliationSummary::default();
        let _ = self.heal_sub_replicated_chunks(&mut summary).await;
        Ok(report)
    }

    /// Audita el inventario físico de un nodo worker comparando los bloques almacenados
    /// contra el catálogo en `chunk_replicas`:
    /// 1. Bloques huérfanos: presentes en el worker pero no en `chunk_replicas` -> DeleteChunk.
    /// 2. Bloques faltantes: registrados en `chunk_replicas` pero no reportados por el worker -> DELETE de chunk_replicas.
    /// 3. Bloques corruptos: registrados en `chunk_replicas` pero con checksum alterado -> DELETE de chunk_replicas + DeleteChunk al worker.
    pub async fn audit_worker_inventory(
        &self,
        node: &NodeRecord,
    ) -> Result<AuditReport, ReconciliationError> {
        let mut report = AuditReport {
            node_id: node.node_id.clone(),
            ..Default::default()
        };

        // 1. Invocar gRPC ListStoredChunks sobre el worker
        let endpoint = if node.network_address.starts_with("http://")
            || node.network_address.starts_with("https://")
        {
            node.network_address.clone()
        } else {
            format!("http://{}", node.network_address)
        };

        let mut client = WorkerServiceClient::connect(endpoint)
            .await
            .map_err(|e| {
                ReconciliationError::Grpc(format!(
                    "Fallo al conectar con worker {} en {}: {}",
                    node.node_id, node.network_address, e
                ))
            })?;

        let resp = client
            .list_stored_chunks(ListStoredChunksRequest {
                file_id: String::new(),
            })
            .await
            .map_err(|e| {
                ReconciliationError::Grpc(format!(
                    "Fallo en RPC list_stored_chunks hacia worker {}: {}",
                    node.node_id, e
                ))
            })?
            .into_inner();

        report.total_reported_chunks = resp.chunks.len();

        // 2. Consultar réplicas asignadas a este worker en SQLite
        let db_replicas: Vec<(String, i64, i64, String)> = sqlx::query_as(
            r#"
            SELECT file_id, version_number, chunk_index, sha256_checksum
            FROM chunk_replicas
            WHERE node_id = ?1 AND status = 'COMMITTED';
            "#,
        )
        .bind(&node.node_id)
        .fetch_all(&self.pool)
        .await?;

        // Mapeo (file_id, version, chunk_index) -> expected_sha256
        let mut db_map = HashMap::new();
        for (fid, ver, idx, sha) in &db_replicas {
            db_map.insert((fid.clone(), *ver as u32, *idx as u32), sha.clone());
        }

        // Mapeo (file_id, version, chunk_index) -> StoredChunkInfo reportado por worker
        let mut worker_map = HashMap::new();
        for chunk in &resp.chunks {
            worker_map.insert(
                (chunk.file_id.clone(), chunk.version, chunk.chunk_index),
                chunk.clone(),
            );
        }

        // 3. Detectar y remediar bloques corruptos o faltantes
        for ((fid, ver, idx), expected_sha) in &db_map {
            match worker_map.get(&(fid.clone(), *ver, *idx)) {
                None => {
                    // Bloque faltante: el worker no lo tiene
                    warn!(
                        node_id = %node.node_id,
                        file_id = %fid,
                        version = ver,
                        chunk_index = idx,
                        "Bloque registrado en catálogo ausente en worker; removiendo réplica para auto-recuperación"
                    );
                    sqlx::query(
                        r#"
                        DELETE FROM chunk_replicas
                        WHERE node_id = ?1 AND file_id = ?2 AND version_number = ?3 AND chunk_index = ?4;
                        "#,
                    )
                    .bind(&node.node_id)
                    .bind(fid)
                    .bind(*ver as i64)
                    .bind(*idx as i64)
                    .execute(&self.pool)
                    .await?;

                    report.missing_replicas_removed += 1;
                }
                Some(stored) => {
                    if !stored.sha256_checksum.eq_ignore_ascii_case(expected_sha) {
                        // Bloque corrupto: checksum adulterado o discrepante
                        warn!(
                            node_id = %node.node_id,
                            file_id = %fid,
                            version = ver,
                            chunk_index = idx,
                            expected_sha = %expected_sha,
                            worker_sha = %stored.sha256_checksum,
                            "Bloque corrupto detectado en worker; removiendo réplica y ordenando purga"
                        );
                        sqlx::query(
                            r#"
                            DELETE FROM chunk_replicas
                            WHERE node_id = ?1 AND file_id = ?2 AND version_number = ?3 AND chunk_index = ?4;
                            "#,
                        )
                        .bind(&node.node_id)
                        .bind(fid)
                        .bind(*ver as i64)
                        .bind(*idx as i64)
                        .execute(&self.pool)
                        .await?;

                        let _ = Self::send_delete_chunk_to_worker(
                            &node.network_address,
                            fid,
                            *ver,
                            *idx,
                        )
                        .await;

                        report.corrupted_replicas_removed += 1;
                    }
                }
            }
        }

        // 4. Detectar y purgar bloques huérfanos (presentes en worker pero no en catálogo para este nodo)
        for (key, chunk) in &worker_map {
            if !db_map.contains_key(key) {
                info!(
                    node_id = %node.node_id,
                    file_id = %chunk.file_id,
                    version = chunk.version,
                    chunk_index = chunk.chunk_index,
                    "Bloque huérfano detectado en worker; purgando físicamente con DeleteChunk"
                );

                if let Err(e) = Self::send_delete_chunk_to_worker(
                    &node.network_address,
                    &chunk.file_id,
                    chunk.version,
                    chunk.chunk_index,
                )
                .await
                {
                    warn!(
                        node_id = %node.node_id,
                        file_id = %chunk.file_id,
                        version = chunk.version,
                        chunk_index = chunk.chunk_index,
                        "Fallo al purgar bloque huérfano en worker: {}", e
                    );
                } else {
                    report.orphan_chunks_purged += 1;
                }
            }
        }

        info!(
            node_id = %node.node_id,
            total_chunks = report.total_reported_chunks,
            orphans_purged = report.orphan_chunks_purged,
            missing = report.missing_replicas_removed,
            corrupted = report.corrupted_replicas_removed,
            "Auditoría de inventario físico completada para worker"
        );

        Ok(report)
    }

    /// Audita todos los chunks pertenecientes a archivos vivos y recupera la redundancia
    /// cuando el número de réplicas en nodos `HEALTHY` es menor a `replication_factor`.
    async fn heal_sub_replicated_chunks(
        &self,
        summary: &mut ReconciliationSummary,
    ) -> Result<(), sqlx::Error> {
        // Consultar bloques pertenecientes a versiones de archivos vivos
        // cuya cantidad de réplicas en nodos HEALTHY sea menor al factor objetivo
        let sub_replicated: Vec<(String, i64, i64, String, i64)> = sqlx::query_as(
            r#"
            SELECT 
                cr.file_id,
                cr.version_number,
                cr.chunk_index,
                MIN(cr.sha256_checksum) AS sha256_checksum,
                COUNT(CASE WHEN n.status = 'HEALTHY' THEN 1 END) AS healthy_count
            FROM chunk_replicas cr
            JOIN nodes n ON cr.node_id = n.node_id
            JOIN file_versions fv ON cr.file_id = fv.file_id AND cr.version_number = fv.version_number
            JOIN files f ON fv.file_id = f.file_id
            WHERE cr.status = 'COMMITTED'
            GROUP BY cr.file_id, cr.version_number, cr.chunk_index
            HAVING healthy_count < ?1;
            "#,
        )
        .bind(self.replication_factor as i64)
        .fetch_all(&self.pool)
        .await?;

        summary.sub_replicated_chunks_detected = sub_replicated.len();

        for (file_id, version_num_i64, chunk_idx_i64, expected_sha, healthy_count) in sub_replicated
        {
            let version = version_num_i64 as u32;
            let chunk_index = chunk_idx_i64 as u32;

            if healthy_count <= 0 {
                warn!(
                    file_id = %file_id,
                    version,
                    chunk_index,
                    "Bloque sub-replicado con 0 réplicas saludables en el clúster; imposible auto-recuperar en este ciclo"
                );
                continue;
            }

            // Consultar réplicas existentes (para excluir nodos actuales y localizar donantes sanos)
            let replicas: Vec<(String, Option<String>, Option<String>, String)> = sqlx::query_as(
                r#"
                SELECT 
                    cr.node_id,
                    n.status,
                    n.network_address,
                    cr.sha256_checksum
                FROM chunk_replicas cr
                LEFT JOIN nodes n ON cr.node_id = n.node_id
                WHERE cr.file_id = ?1 
                  AND cr.version_number = ?2 
                  AND cr.chunk_index = ?3
                  AND cr.status = 'COMMITTED';
                "#,
            )
            .bind(&file_id)
            .bind(version_num_i64)
            .bind(chunk_idx_i64)
            .fetch_all(&self.pool)
            .await?;

            let mut exclude_nodes: Vec<String> = replicas.iter().map(|r| r.0.clone()).collect();
            let healthy_donors: Vec<(&str, &str, &str)> = replicas
                .iter()
                .filter(|r| r.1.as_deref() == Some("HEALTHY") && r.2.is_some())
                .map(|r| (r.0.as_str(), r.2.as_deref().unwrap(), r.3.as_str()))
                .collect();

            if healthy_donors.is_empty() {
                warn!(
                    file_id = %file_id,
                    version,
                    chunk_index,
                    "No se hallaron donantes sanos con dirección de red accesible para el bloque"
                );
                continue;
            }

            // 1. Leer en streaming el bloque desde un worker sano donante (RetrieveChunk)
            let mut chunk_bytes: Option<Vec<u8>> = None;
            for (donor_id, donor_addr, donor_sha) in &healthy_donors {
                match Self::retrieve_chunk_from_worker(
                    donor_addr,
                    &file_id,
                    version,
                    chunk_index,
                    donor_sha,
                )
                .await
                {
                    Ok(bytes) => {
                        chunk_bytes = Some(bytes);
                        break;
                    }
                    Err(e) => {
                        warn!(
                            file_id = %file_id,
                            version,
                            chunk_index,
                            donor_node = %donor_id,
                            "Fallo al recuperar bloque desde worker donante: {}", e
                        );
                    }
                }
            }

            let data = match chunk_bytes {
                Some(b) => b,
                None => {
                    error!(
                        file_id = %file_id,
                        version,
                        chunk_index,
                        "Todos los donantes sanos fallaron al entregar el bloque; saltando chunk"
                    );
                    continue;
                }
            };

            let needed = self.replication_factor.saturating_sub(healthy_count as usize);
            let chunk_len = data.len() as u64;

            for _ in 0..needed {
                // Seleccionar un nuevo nodo destino mediante PlacementEngine (excluyendo nodos actuales)
                let selected_nodes = match self
                    .placement_engine
                    .select_nodes_for_chunk(1, chunk_len, &exclude_nodes)
                    .await
                {
                    Ok(nodes) if !nodes.is_empty() => nodes,
                    Ok(_) | Err(PlacementError::InsufficientHealthyNodes { .. }) => {
                        warn!(
                            file_id = %file_id,
                            version,
                            chunk_index,
                            "Nodos sanos insuficientes para completar el factor de replicación objetivo"
                        );
                        break;
                    }
                    Err(e) => {
                        error!(
                            file_id = %file_id,
                            version,
                            chunk_index,
                            "Error en PlacementEngine al seleccionar nodo para self-healing: {}", e
                        );
                        break;
                    }
                };

                let target_node = &selected_nodes[0];

                // Transmitir al nuevo worker sano seleccionado (StoreChunk)
                match Self::stream_chunk_to_worker(
                    &target_node.network_address,
                    &file_id,
                    version,
                    chunk_index,
                    &data,
                    &expected_sha,
                )
                .await
                {
                    Ok(()) => {
                        // Insertar nueva réplica en chunk_replicas en SQLite con estado COMMITTED
                        sqlx::query(
                            r#"
                            INSERT INTO chunk_replicas (file_id, version_number, chunk_index, node_id, sha256_checksum, status)
                            VALUES (?1, ?2, ?3, ?4, ?5, 'COMMITTED');
                            "#,
                        )
                        .bind(&file_id)
                        .bind(version_num_i64)
                        .bind(chunk_idx_i64)
                        .bind(&target_node.node_id)
                        .bind(&expected_sha)
                        .execute(&self.pool)
                        .await?;

                        exclude_nodes.push(target_node.node_id.clone());
                        summary.replicated_chunks += 1;
                        info!(
                            file_id = %file_id,
                            version,
                            chunk_index,
                            target_node = %target_node.node_id,
                            target_addr = %target_node.network_address,
                            "Réplica re-replicada exitosamente por el motor de auto-recuperación (Self-Healing)"
                        );
                    }
                    Err(e) => {
                        error!(
                            file_id = %file_id,
                            version,
                            chunk_index,
                            target_node = %target_node.node_id,
                            "Fallo al transmitir réplica al nodo destino: {}", e
                        );
                        exclude_nodes.push(target_node.node_id.clone());
                    }
                }
            }
        }

        Ok(())
    }

    /// Consulta las órdenes de `pending_purges` para nodos que hayan vuelto a estado `HEALTHY`,
    /// despacha los correspondientes `DeleteChunk` vía gRPC y remueve las filas procesadas.
    async fn drain_pending_purges(
        &self,
        summary: &mut ReconciliationSummary,
    ) -> Result<(), sqlx::Error> {
        let purges: Vec<(i64, String, String, i64, i64, String)> = sqlx::query_as(
            r#"
            SELECT 
                pp.id,
                pp.node_id,
                pp.file_id,
                pp.version,
                pp.chunk_index,
                n.network_address
            FROM pending_purges pp
            JOIN nodes n ON pp.node_id = n.node_id
            WHERE n.status = 'HEALTHY'
            ORDER BY pp.id ASC;
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        for (purge_id, node_id, file_id, version_i64, chunk_idx_i64, network_addr) in purges {
            let version = version_i64 as u32;
            let chunk_index = chunk_idx_i64 as u32;

            match Self::send_delete_chunk_to_worker(
                &network_addr,
                &file_id,
                version,
                chunk_index,
            )
            .await
            {
                Ok(()) => {
                    sqlx::query("DELETE FROM pending_purges WHERE id = ?1;")
                        .bind(purge_id)
                        .execute(&self.pool)
                        .await?;

                    summary.drained_purges += 1;
                    info!(
                        purge_id,
                        node_id = %node_id,
                        file_id = %file_id,
                        version,
                        chunk_index,
                        "Purga diferida completada y removida de pending_purges"
                    );
                }
                Err(e) => {
                    warn!(
                        purge_id,
                        node_id = %node_id,
                        worker_addr = %network_addr,
                        "Worker HEALTHY no pudo procesar DeleteChunk diferido (se reintentará en el siguiente ciclo): {}", e
                    );
                }
            }
        }

        Ok(())
    }

    /// Conecta con un worker donante y lee en streaming el bloque físico,
    /// validando el digest SHA-256 esperado.
    async fn retrieve_chunk_from_worker(
        worker_addr: &str,
        file_id: &str,
        version: u32,
        chunk_index: u32,
        expected_sha256: &str,
    ) -> Result<Vec<u8>, String> {
        let endpoint = if worker_addr.starts_with("http://") || worker_addr.starts_with("https://") {
            worker_addr.to_string()
        } else {
            format!("http://{}", worker_addr)
        };

        let mut client = WorkerServiceClient::connect(endpoint)
            .await
            .map_err(|e| format!("Conexión gRPC fallida con worker donante {}: {}", worker_addr, e))?;

        let req = RetrieveChunkRequest {
            file_id: file_id.to_string(),
            version,
            chunk_index,
            offset: 0,
        };

        let mut stream = client
            .retrieve_chunk(req)
            .await
            .map_err(|e| format!("Error en RPC retrieve_chunk hacia {}: {}", worker_addr, e))?
            .into_inner();

        let mut buffer = Vec::new();
        let mut expected_size: Option<u64> = None;

        while let Some(item) = stream
            .message()
            .await
            .map_err(|e| format!("Stream interrumpido desde worker donante {}: {}", worker_addr, e))?
        {
            match item.payload {
                Some(retrieve_chunk_response::Payload::Metadata(meta)) => {
                    expected_size = Some(meta.total_chunk_size);
                }
                Some(retrieve_chunk_response::Payload::Data(bytes)) => {
                    buffer.extend_from_slice(&bytes);
                }
                None => {}
            }
        }

        if let Some(expected_sz) = expected_size {
            if buffer.len() as u64 != expected_sz {
                return Err(format!(
                    "Worker donante {} transmitió tamaño incompleto: esperado={}, recibido={}",
                    worker_addr, expected_sz, buffer.len()
                ));
            }
        }

        let calculated_sha256 = hex::encode(Sha256::digest(&buffer));
        if !calculated_sha256.eq_ignore_ascii_case(expected_sha256) {
            return Err(format!(
                "Disparidad de checksum en worker donante {} para chunk {}: esperado={}, calculado={}",
                worker_addr, chunk_index, expected_sha256, calculated_sha256
            ));
        }

        Ok(buffer)
    }

    /// Transmite un bloque físico en streaming gRPC (StoreChunk) hacia el worker destino seleccionado.
    async fn stream_chunk_to_worker(
        worker_addr: &str,
        file_id: &str,
        version: u32,
        chunk_index: u32,
        chunk_bytes: &[u8],
        chunk_sha256: &str,
    ) -> Result<(), String> {
        let endpoint = if worker_addr.starts_with("http://") || worker_addr.starts_with("https://") {
            worker_addr.to_string()
        } else {
            format!("http://{}", worker_addr)
        };

        let mut client = WorkerServiceClient::connect(endpoint)
            .await
            .map_err(|e| format!("Conexión gRPC fallida con worker destino {}: {}", worker_addr, e))?;

        let (tx, rx) = tokio::sync::mpsc::channel(16);

        // 1. Enviar encabezado de metadatos
        let metadata_req = StoreChunkRequest {
            payload: Some(store_chunk_request::Payload::Metadata(ChunkMetadata {
                file_id: file_id.to_string(),
                version,
                chunk_index,
                total_chunk_size: chunk_bytes.len() as u64,
                sha256_checksum: chunk_sha256.to_string(),
            })),
        };

        tx.send(metadata_req)
            .await
            .map_err(|e| format!("Fallo al encolar metadatos en stream hacia {}: {}", worker_addr, e))?;

        // 2. Transmisión de datos en bloques de 64 KB
        let chunk_data = chunk_bytes.to_vec();
        tokio::spawn(async move {
            for piece in chunk_data.chunks(64 * 1024) {
                let req = StoreChunkRequest {
                    payload: Some(store_chunk_request::Payload::Data(piece.to_vec())),
                };
                if tx.send(req).await.is_err() {
                    break;
                }
            }
        });

        // 3. Esperar confirmación
        let resp = client
            .store_chunk(ReceiverStream::new(rx))
            .await
            .map_err(|e| format!("Error en StoreChunk hacia {}: {}", worker_addr, e))?
            .into_inner();

        if !resp.success {
            return Err(format!(
                "Worker destino {} rechazó el chunk: (código={}) {}",
                worker_addr, resp.error_code, resp.message
            ));
        }

        if !resp.verified_sha256.eq_ignore_ascii_case(chunk_sha256) {
            return Err(format!(
                "Discrepancia de checksum reportada por worker destino {}: esperado={}, worker={}",
                worker_addr, chunk_sha256, resp.verified_sha256
            ));
        }

        Ok(())
    }

    /// Despacha una solicitud gRPC `DeleteChunk` hacia un worker.
    async fn send_delete_chunk_to_worker(
        worker_addr: &str,
        file_id: &str,
        version: u32,
        chunk_index: u32,
    ) -> Result<(), String> {
        let endpoint = if worker_addr.starts_with("http://") || worker_addr.starts_with("https://") {
            worker_addr.to_string()
        } else {
            format!("http://{}", worker_addr)
        };

        let mut client = WorkerServiceClient::connect(endpoint)
            .await
            .map_err(|e| format!("Fallo de conexión gRPC con {}: {}", worker_addr, e))?;

        let req = DeleteChunkRequest {
            file_id: file_id.to_string(),
            version,
            chunk_index,
        };

        let resp = client
            .delete_chunk(req)
            .await
            .map_err(|e| format!("Error en RPC delete_chunk: {}", e))?
            .into_inner();

        if !resp.success {
            return Err(format!("Worker reportó fallo en DeleteChunk: {}", resp.message));
        }

        Ok(())
    }

    /// Inicia el bucle continuo del reconciliador con soporte para apagado limpio.
    pub async fn start(self, mut shutdown_rx: watch::Receiver<bool>) {
        info!(
            interval_secs = self.interval.as_secs_f32(),
            replication_factor = self.replication_factor,
            "Iniciando motor de auto-recuperación y reconciliación de réplicas"
        );

        let mut timer = interval(self.interval);
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = timer.tick() => {
                    if let Err(e) = self.tick().await {
                        error!("Fallo en ciclo de reconciliación: {}", e);
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }

        info!("Motor de reconciliación finalizado.");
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

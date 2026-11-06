use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use common::{
    store_chunk_request,
    worker_service_client::WorkerServiceClient,
    worker_service_server::WorkerServiceServer,
    ChunkMetadata, DeleteChunkRequest, ListStoredChunksRequest, RetrieveChunkRequest,
    StorageErrorCode, StoreChunkRequest,
};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::transport::Server;
use worker::{StorageEngine, WorkerServiceImpl};

/// Inicia un servidor gRPC Worker en un puerto efímero local (`127.0.0.1:0`)
/// y devuelve la dirección escuchada junto con el directorio temporal de almacenamiento.
async fn spawn_test_worker() -> (SocketAddr, tempfile::TempDir, Arc<StorageEngine>) {
    let temp_dir = tempfile::tempdir().expect("Creación de directorio temporal");
    let storage = Arc::new(StorageEngine::new(temp_dir.path()));
    let service = WorkerServiceImpl::new(storage.clone(), "test-worker-node");

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("Binding en puerto efímero");
    let addr = listener.local_addr().expect("Dirección local del listener");

    tokio::spawn(async move {
        Server::builder()
            .add_service(WorkerServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("Servidor gRPC de prueba");
    });

    (addr, temp_dir, storage)
}

/// Recorre recursivamente un directorio para comprobar si existe algún archivo
/// con una extensión determinada (ej. ".tmp").
fn count_files_with_extension(dir: &Path, extension: &str) -> usize {
    let mut count = 0;
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                count += count_files_with_extension(&path, extension);
            } else if path
                .extension()
                .map(|ext| ext == extension)
                .unwrap_or(false)
            {
                count += 1;
            }
        }
    }
    count
}

#[tokio::test]
async fn test_corrupted_checksum_rollback_and_cleanup() {
    let (addr, temp_dir, _storage) = spawn_test_worker().await;
    let mut client = WorkerServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Conexión al servidor de prueba");

    // 1. Generar payload de prueba (128 KB)
    let payload_size = 128 * 1024;
    let sample_data: Vec<u8> = (0..payload_size).map(|i| (i % 251) as u8).collect();

    // Checksum falso/adulterado deliberadamente
    let fake_checksum = "0000000000000000000000000000000000000000000000000000000000000000".to_string();

    let file_id = "corrupted-file-test";
    let version = 1;
    let chunk_index = 0;

    let (tx, rx) = tokio::sync::mpsc::channel(16);

    // Enviar primer mensaje: metadatos con checksum adulterado
    tx.send(StoreChunkRequest {
        payload: Some(store_chunk_request::Payload::Metadata(ChunkMetadata {
            file_id: file_id.to_string(),
            version,
            chunk_index,
            total_chunk_size: payload_size as u64,
            sha256_checksum: fake_checksum.clone(),
        })),
    })
    .await
    .unwrap();

    // Enviar bloques de datos
    let data_copy = sample_data.clone();
    tokio::spawn(async move {
        for chunk in data_copy.chunks(32 * 1024) {
            let req = StoreChunkRequest {
                payload: Some(store_chunk_request::Payload::Data(chunk.to_vec())),
            };
            if tx.send(req).await.is_err() {
                break;
            }
        }
    });

    let response = client
        .store_chunk(ReceiverStream::new(rx))
        .await
        .expect("Llamada gRPC exitosa a nivel transporte")
        .into_inner();

    // 2. Verificar que el daemon detectó la corrupción y rechazó la subida
    assert!(
        !response.success,
        "La operación debió fallar por checksum adulterado"
    );
    assert_eq!(
        response.error_code,
        StorageErrorCode::StorageErrorChecksumMismatch as i32,
        "El código de error debe ser STORAGE_ERROR_CHECKSUM_MISMATCH"
    );
    assert!(
        !response.verified_sha256.is_empty(),
        "El hash calculado debió ser devuelto en la respuesta"
    );

    // 3. Verificar que NO existen archivos temporales (.tmp) ni el archivo final (.bin)
    let tmp_files_count = count_files_with_extension(temp_dir.path(), "tmp");
    assert_eq!(
        tmp_files_count, 0,
        "No debe quedar ningún archivo temporal huérfano (.tmp) en disco"
    );

    let bin_files_count = count_files_with_extension(temp_dir.path(), "bin");
    assert_eq!(
        bin_files_count, 0,
        "No debe haberse creado ningún archivo final (.bin) ante falla de checksum"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_concurrent_io_50_files_of_5mb() {
    let (addr, _temp_dir, _storage) = spawn_test_worker().await;
    let endpoint = format!("http://{}", addr);

    let num_files = 50;
    let file_size: usize = 5 * 1024 * 1024; // 5 MB por archivo
    let chunk_send_size: usize = 64 * 1024; // Transmisión en fragmentos de 64 KB

    println!(
        "Iniciando prueba concurrente: {} archivos de {} MB (Total: {} MB)",
        num_files,
        file_size / (1024 * 1024),
        (num_files * file_size) / (1024 * 1024)
    );

    let mut handles = Vec::with_capacity(num_files);

    for file_num in 0..num_files {
        let ep = endpoint.clone();
        let handle = tokio::spawn(async move {
            let mut client = WorkerServiceClient::connect(ep)
                .await
                .expect("Conexión cliente worker");

            let file_id = format!("concurrent-file-{:03}", file_num);
            let version = 1;
            let chunk_index = 0;

            // Generar payload determinístico para cada archivo
            let mut payload = Vec::with_capacity(file_size);
            for i in 0..file_size {
                payload.push(((file_num as usize + i) % 256) as u8);
            }

            // Calcular SHA-256 esperado
            let mut hasher = Sha256::new();
            hasher.update(&payload);
            let expected_sha256 = hex::encode(hasher.finalize());

            // 1. Escritura streaming (StoreChunk)
            let (tx, rx) = tokio::sync::mpsc::channel(16);

            // Mensaje 1: Encabezado de metadatos
            tx.send(StoreChunkRequest {
                payload: Some(store_chunk_request::Payload::Metadata(ChunkMetadata {
                    file_id: file_id.clone(),
                    version,
                    chunk_index,
                    total_chunk_size: file_size as u64,
                    sha256_checksum: expected_sha256.clone(),
                })),
            })
            .await
            .expect("Envío de metadatos");

            // Envío en paquetes de 64 KB
            let payload_clone = payload.clone();
            tokio::spawn(async move {
                for piece in payload_clone.chunks(chunk_send_size) {
                    let req = StoreChunkRequest {
                        payload: Some(store_chunk_request::Payload::Data(piece.to_vec())),
                    };
                    if tx.send(req).await.is_err() {
                        break;
                    }
                }
            });

            let store_resp = client
                .store_chunk(ReceiverStream::new(rx))
                .await
                .expect("Respuesta de StoreChunk")
                .into_inner();

            assert!(
                store_resp.success,
                "StoreChunk debió ser exitoso para {}",
                file_id
            );
            assert_eq!(
                store_resp.bytes_written, file_size as u64,
                "Bytes escritos no coinciden para {}",
                file_id
            );
            assert_eq!(
                store_resp.verified_sha256.to_lowercase(),
                expected_sha256.to_lowercase(),
                "Checksum verificado no coincide para {}",
                file_id
            );

            // 2. Lectura streaming (RetrieveChunk)
            let mut retrieve_stream = client
                .retrieve_chunk(RetrieveChunkRequest {
                    file_id: file_id.clone(),
                    version,
                    chunk_index,
                    offset: 0,
                })
                .await
                .expect("Respuesta de RetrieveChunk")
                .into_inner();

            // Leer encabezado
            let header_msg = retrieve_stream
                .message()
                .await
                .expect("Mensaje de encabezado recibido")
                .expect("Encabezado presente");

            match header_msg.payload {
                Some(common::retrieve_chunk_response::Payload::Metadata(meta)) => {
                    assert_eq!(meta.file_id, file_id);
                    assert_eq!(meta.version, version);
                    assert_eq!(meta.chunk_index, chunk_index);
                    assert_eq!(meta.total_chunk_size, file_size as u64);
                }
                _ => panic!("El primer mensaje de RetrieveChunk debe ser Metadata"),
            }

            // Recolectar bytes del stream
            let mut received_bytes = Vec::with_capacity(file_size);
            while let Some(msg) = retrieve_stream.message().await.expect("Stream de bytes") {
                match msg.payload {
                    Some(common::retrieve_chunk_response::Payload::Data(bytes)) => {
                        received_bytes.extend_from_slice(&bytes);
                    }
                    _ => panic!("Mensaje inesperado durante recepción de datos"),
                }
            }

            // 3. Verificación de integridad byte a byte
            assert_eq!(
                received_bytes.len(),
                file_size,
                "Longitud recibida no coincide para {}",
                file_id
            );
            assert_eq!(
                received_bytes, payload,
                "El contenido de bytes recuperado difiere del original para {}",
                file_id
            );

            // Verificar checksum de los datos recuperados
            let mut verify_hasher = Sha256::new();
            verify_hasher.update(&received_bytes);
            let retrieved_sha256 = hex::encode(verify_hasher.finalize());
            assert_eq!(
                retrieved_sha256.to_lowercase(),
                expected_sha256.to_lowercase(),
                "El hash de los bytes recuperados no coincide para {}",
                file_id
            );
        });

        handles.push(handle);
    }

    // Esperar la finalización de las 50 tareas concurrentes
    for (idx, handle) in handles.into_iter().enumerate() {
        handle
            .await
            .unwrap_or_else(|e| panic!("Tarea {} falló con pánico: {:?}", idx, e));
    }

    println!("Prueba concurrente de 50 archivos de 5 MB completada con éxito!");
}

#[tokio::test]
async fn test_list_stored_chunks_and_metadata_persistence() {
    let (addr, _temp_dir, storage) = spawn_test_worker().await;
    let mut client = WorkerServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Conexión al servidor de prueba");

    // Helper para subir un bloque completo
    async fn upload_chunk(
        client: &mut WorkerServiceClient<tonic::transport::Channel>,
        file_id: &str,
        version: u32,
        chunk_index: u32,
        data: &[u8],
    ) -> String {
        let mut hasher = Sha256::new();
        hasher.update(data);
        let checksum = hex::encode(hasher.finalize());

        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tx.send(StoreChunkRequest {
            payload: Some(store_chunk_request::Payload::Metadata(ChunkMetadata {
                file_id: file_id.to_string(),
                version,
                chunk_index,
                total_chunk_size: data.len() as u64,
                sha256_checksum: checksum.clone(),
            })),
        })
        .await
        .unwrap();

        let data_vec = data.to_vec();
        tokio::spawn(async move {
            let _ = tx
                .send(StoreChunkRequest {
                    payload: Some(store_chunk_request::Payload::Data(data_vec)),
                })
                .await;
        });

        let resp = client
            .store_chunk(ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        assert!(resp.success);
        checksum
    }

    // 1. Subir chunks: file-A v1 c0, file-A v1 c1, file-B v1 c0
    let data_a0 = b"Hello chunk A0";
    let hash_a0 = upload_chunk(&mut client, "file-A", 1, 0, data_a0).await;

    let data_a1 = b"Hello chunk A1 with more bytes!";
    let hash_a1 = upload_chunk(&mut client, "file-A", 1, 1, data_a1).await;

    let data_b0 = b"Hello chunk B0";
    let hash_b0 = upload_chunk(&mut client, "file-B", 1, 0, data_b0).await;

    // 2. Verificar que los archivos .meta existen físicamente en disco y contienen JSON válido
    let meta_a0_path = storage.chunk_meta_path("file-A", 1, 0);
    assert!(meta_a0_path.exists(), "chunk_0.meta debe existir en disco");

    let meta_a0_content = tokio::fs::read_to_string(&meta_a0_path).await.unwrap();
    let meta_a0_json: serde_json::Value = serde_json::from_str(&meta_a0_content).unwrap();
    assert_eq!(meta_a0_json["sha256_checksum"], hash_a0);
    assert_eq!(meta_a0_json["size_bytes"], data_a0.len() as u64);

    // 3. Simular una subida en curso para "file-C" creando una sesión sin commit (archivos .tmp en disco)
    let in_progress_session = storage
        .create_upload_session("file-C", 1, 0, "".into())
        .await
        .unwrap();
    assert!(
        in_progress_session.temp_path().exists(),
        "El archivo temporal debe existir"
    );

    // 4. ListStoredChunks sin filtro: debe devolver file-A c0, file-A c1, file-B c0 y OMITIR file-C (.tmp)
    let list_all_resp = client
        .list_stored_chunks(ListStoredChunksRequest {
            file_id: "".to_string(),
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(
        list_all_resp.chunks.len(),
        3,
        "Deben reportarse exactamente 3 chunks persistidos"
    );

    // Comprobar orden determinista y contenido
    let c0 = &list_all_resp.chunks[0];
    assert_eq!(c0.file_id, "file-A");
    assert_eq!(c0.version, 1);
    assert_eq!(c0.chunk_index, 0);
    assert_eq!(c0.size_bytes, data_a0.len() as u64);
    assert_eq!(c0.sha256_checksum, hash_a0);

    let c1 = &list_all_resp.chunks[1];
    assert_eq!(c1.file_id, "file-A");
    assert_eq!(c1.version, 1);
    assert_eq!(c1.chunk_index, 1);
    assert_eq!(c1.size_bytes, data_a1.len() as u64);
    assert_eq!(c1.sha256_checksum, hash_a1);

    let c2 = &list_all_resp.chunks[2];
    assert_eq!(c2.file_id, "file-B");
    assert_eq!(c2.version, 1);
    assert_eq!(c2.chunk_index, 0);
    assert_eq!(c2.size_bytes, data_b0.len() as u64);
    assert_eq!(c2.sha256_checksum, hash_b0);

    // 5. ListStoredChunks con filtro por file_id: "file-A"
    let list_a_resp = client
        .list_stored_chunks(ListStoredChunksRequest {
            file_id: "file-A".to_string(),
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(
        list_a_resp.chunks.len(),
        2,
        "Solo deben listarse los 2 chunks de file-A"
    );
    assert_eq!(list_a_resp.chunks[0].chunk_index, 0);
    assert_eq!(list_a_resp.chunks[1].chunk_index, 1);

    // 6. Eliminar chunk (file-A, v1, c0): debe borrar tanto .bin como .meta
    let bin_a0_path = storage.chunk_path("file-A", 1, 0);
    assert!(bin_a0_path.exists());
    assert!(meta_a0_path.exists());

    let del_resp = client
        .delete_chunk(DeleteChunkRequest {
            file_id: "file-A".to_string(),
            version: 1,
            chunk_index: 0,
        })
        .await
        .unwrap()
        .into_inner();

    assert!(del_resp.success);
    assert_eq!(del_resp.chunks_deleted, 1);

    // Comprobar que tanto el binario como el metadato fueron erradicados
    assert!(
        !bin_a0_path.exists(),
        "El archivo .bin debió haber sido eliminado"
    );
    assert!(
        !meta_a0_path.exists(),
        "El archivo .meta debió haber sido eliminado"
    );

    // 7. Re-listar tras el borrado
    let list_after_delete = client
        .list_stored_chunks(ListStoredChunksRequest {
            file_id: "".to_string(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(list_after_delete.chunks.len(), 2);
    assert_eq!(list_after_delete.chunks[0].file_id, "file-A");
    assert_eq!(list_after_delete.chunks[0].chunk_index, 1);
    assert_eq!(list_after_delete.chunks[1].file_id, "file-B");

    // 8. Limpiar la sesión temporal en curso (drop)
    drop(in_progress_session);
}

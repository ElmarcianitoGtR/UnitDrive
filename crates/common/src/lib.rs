//! Crate común del Sistema de Archivos Distribuido (DFS).
//!
//! Contiene las definiciones Protobuf compiladas y tipos compartidos
//! entre el orquestador y los nodos worker.

pub mod proto {
    tonic::include_proto!("dfs");
}

pub use proto::*;

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn test_store_chunk_request_data_serialization_roundtrip() {
        // Simular un bloque de datos binario (ej. un payload de 64 KB con patrón de bytes)
        let sample_data: Vec<u8> = (0..65536).map(|i| (i % 256) as u8).collect();

        let request = StoreChunkRequest {
            payload: Some(store_chunk_request::Payload::Data(sample_data.clone())),
        };

        // Serializar a buffer de bytes en memoria
        let mut buffer = Vec::new();
        request
            .encode(&mut buffer)
            .expect("La serialización de StoreChunkRequest con payload de datos debe ser exitosa");

        assert!(!buffer.is_empty(), "El buffer serializado no debe estar vacío");

        // Deserializar desde el buffer binario
        let decoded = StoreChunkRequest::decode(&buffer[..])
            .expect("La deserialización de StoreChunkRequest debe ser exitosa");

        // Verificar que el payload se recuperó intacto y sin corrupción de bytes
        match decoded.payload {
            Some(store_chunk_request::Payload::Data(bytes)) => {
                assert_eq!(
                    bytes.len(),
                    sample_data.len(),
                    "La longitud de bytes debe coincidir exactamente"
                );
                assert_eq!(
                    bytes, sample_data,
                    "El contenido del buffer binario debe coincidir exactamente byte por byte sin corrupción"
                );
            }
            _ => panic!("Se esperaba un payload de tipo Data"),
        }
    }

    #[test]
    fn test_store_chunk_request_metadata_serialization_roundtrip() {
        let metadata = ChunkMetadata {
            file_id: "test-file-uuid-1234".to_string(),
            version: 1,
            chunk_index: 0,
            total_chunk_size: 1048576,
            sha256_checksum: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".to_string(),
        };

        let request = StoreChunkRequest {
            payload: Some(store_chunk_request::Payload::Metadata(metadata.clone())),
        };

        let mut buffer = Vec::new();
        request
            .encode(&mut buffer)
            .expect("La serialización de StoreChunkRequest con metadatos debe ser exitosa");

        let decoded = StoreChunkRequest::decode(&buffer[..])
            .expect("La deserialización de StoreChunkRequest con metadatos debe ser exitosa");

        match decoded.payload {
            Some(store_chunk_request::Payload::Metadata(meta)) => {
                assert_eq!(meta.file_id, metadata.file_id);
                assert_eq!(meta.version, metadata.version);
                assert_eq!(meta.chunk_index, metadata.chunk_index);
                assert_eq!(meta.total_chunk_size, metadata.total_chunk_size);
                assert_eq!(meta.sha256_checksum, metadata.sha256_checksum);
            }
            _ => panic!("Se esperaba un payload de tipo Metadata"),
        }
    }
}

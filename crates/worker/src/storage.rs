use std::fmt;
use std::path::{Path, PathBuf};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::fs::{self, File};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, SeekFrom};
use uuid::Uuid;

pub const CHUNK_STREAM_BUFFER_SIZE: usize = 64 * 1024; // 64 KB

/// Estructura de metadatos persistida en disco para cada bloque (`chunk_{index}.meta`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkMetadataFile {
    pub sha256_checksum: String,
    pub size_bytes: u64,
}

#[derive(Debug)]
pub enum StorageError {
    Io(std::io::Error),
    ChecksumMismatch {
        expected: String,
        calculated: String,
    },
    NotFound(String),
    InvalidMetadata(String),
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "I/O error: {}", err),
            Self::ChecksumMismatch {
                expected,
                calculated,
            } => write!(
                f,
                "Checksum mismatch: esperado={}, calculado={}",
                expected, calculated
            ),
            Self::NotFound(msg) => write!(f, "Chunk no encontrado: {}", msg),
            Self::InvalidMetadata(msg) => write!(f, "Metadatos inválidos: {}", msg),
        }
    }
}

impl std::error::Error for StorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<std::io::Error> for StorageError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

/// Motor de almacenamiento local para chunks de datos.
#[derive(Debug, Clone)]
pub struct StorageEngine {
    storage_dir: PathBuf,
}

impl StorageEngine {
    pub fn new(storage_dir: impl Into<PathBuf>) -> Self {
        Self {
            storage_dir: storage_dir.into(),
        }
    }

    /// Directorio base de almacenamiento.
    pub fn root_dir(&self) -> &Path {
        &self.storage_dir
    }

    /// Directorio de chunks para un archivo y versión específicos:
    /// `${STORAGE_DIR}/chunks/{file_id}/{version}`
    pub fn chunk_dir(&self, file_id: &str, version: u32) -> PathBuf {
        self.storage_dir
            .join("chunks")
            .join(file_id)
            .join(version.to_string())
    }

    /// Ruta definitiva del bloque:
    /// `${STORAGE_DIR}/chunks/{file_id}/{version}/chunk_{chunk_index}.bin`
    pub fn chunk_path(&self, file_id: &str, version: u32, chunk_index: u32) -> PathBuf {
        self.chunk_dir(file_id, version)
            .join(format!("chunk_{}.bin", chunk_index))
    }

    /// Ruta definitiva del archivo de metadatos del bloque:
    /// `${STORAGE_DIR}/chunks/{file_id}/{version}/chunk_{chunk_index}.meta`
    pub fn chunk_meta_path(&self, file_id: &str, version: u32, chunk_index: u32) -> PathBuf {
        self.chunk_dir(file_id, version)
            .join(format!("chunk_{}.meta", chunk_index))
    }

    /// Ruta del archivo temporal atómico de datos:
    /// `${STORAGE_DIR}/chunks/{file_id}/{version}/chunk_{chunk_index}.{uuid}.tmp`
    pub fn temp_chunk_path(&self, file_id: &str, version: u32, chunk_index: u32) -> PathBuf {
        self.chunk_dir(file_id, version)
            .join(format!("chunk_{}.{}.tmp", chunk_index, Uuid::new_v4()))
    }

    /// Ruta del archivo temporal atómico de metadatos:
    /// `${STORAGE_DIR}/chunks/{file_id}/{version}/chunk_{chunk_index}.{uuid}.meta.tmp`
    pub fn temp_chunk_meta_path(&self, file_id: &str, version: u32, chunk_index: u32) -> PathBuf {
        self.chunk_dir(file_id, version)
            .join(format!("chunk_{}.{}.meta.tmp", chunk_index, Uuid::new_v4()))
    }

    /// Inicia una sesión de carga de bloque con protección RAII contra archivos huérfanos.
    pub async fn create_upload_session(
        &self,
        file_id: &str,
        version: u32,
        chunk_index: u32,
        expected_checksum: String,
    ) -> Result<ChunkUploadSession, StorageError> {
        let dir = self.chunk_dir(file_id, version);
        fs::create_dir_all(&dir).await?;

        let temp_path = self.temp_chunk_path(file_id, version, chunk_index);
        let final_path = self.chunk_path(file_id, version, chunk_index);
        let temp_meta_path = self.temp_chunk_meta_path(file_id, version, chunk_index);
        let final_meta_path = self.chunk_meta_path(file_id, version, chunk_index);

        let file = File::create(&temp_path).await?;

        Ok(ChunkUploadSession {
            temp_path,
            final_path,
            temp_meta_path,
            final_meta_path,
            file: Some(file),
            hasher: Sha256::new(),
            expected_checksum,
            bytes_written: 0,
            committed: false,
        })
    }

    /// Abre un chunk para lectura verificando su existencia previa.
    pub async fn open_chunk_reader(
        &self,
        file_id: &str,
        version: u32,
        chunk_index: u32,
        offset: u64,
    ) -> Result<(File, u64), StorageError> {
        let path = self.chunk_path(file_id, version, chunk_index);
        if !path.exists() {
            return Err(StorageError::NotFound(format!(
                "file_id={}, version={}, chunk_index={}",
                file_id, version, chunk_index
            )));
        }

        let metadata = fs::metadata(&path).await?;
        let total_size = metadata.len();

        let mut file = File::open(&path).await?;
        if offset > 0 {
            if offset > total_size {
                return Err(StorageError::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!("Offset {} excede tamaño de archivo {}", offset, total_size),
                )));
            }
            file.seek(SeekFrom::Start(offset)).await?;
        }

        Ok((file, total_size))
    }

    /// Elimina un chunk específico (archivo de datos y su archivo .meta) o todas las versiones de un archivo.
    pub async fn delete_chunk(
        &self,
        file_id: &str,
        version: u32,
        chunk_index: u32,
    ) -> Result<u32, StorageError> {
        if version == 0 {
            // Eliminar todas las versiones del archivo
            let file_dir = self.storage_dir.join("chunks").join(file_id);
            if file_dir.exists() {
                fs::remove_dir_all(&file_dir).await?;
                return Ok(1);
            }
            Ok(0)
        } else {
            let chunk_file = self.chunk_path(file_id, version, chunk_index);
            let meta_file = self.chunk_meta_path(file_id, version, chunk_index);
            let mut deleted = 0;
            if chunk_file.exists() {
                fs::remove_file(&chunk_file).await?;
                deleted = 1;
            }
            if meta_file.exists() {
                let _ = fs::remove_file(&meta_file).await;
            }
            Ok(deleted)
        }
    }

    /// Escanea recursivamente `${STORAGE_DIR}/chunks` y retorna el inventario físico de chunks
    /// leyendo directamente los archivos `.meta` precalculados y descartando cualquier archivo temporal (`*.tmp`).
    pub async fn list_stored_chunks(
        &self,
        filter_file_id: Option<&str>,
    ) -> Result<Vec<common::proto::StoredChunkInfo>, StorageError> {
        let chunks_dir = self.storage_dir.join("chunks");
        if !chunks_dir.exists() {
            return Ok(Vec::new());
        }

        let mut results = Vec::new();
        let mut target_file_dirs = Vec::new();

        if let Some(fid) = filter_file_id.filter(|s| !s.is_empty()) {
            let p = chunks_dir.join(fid);
            if p.is_dir() {
                target_file_dirs.push((fid.to_string(), p));
            }
        } else {
            let mut entries = fs::read_dir(&chunks_dir).await?;
            while let Some(entry) = entries.next_entry().await? {
                let path = entry.path();
                if path.is_dir() {
                    if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                        target_file_dirs.push((name.to_string(), path));
                    }
                }
            }
        }

        for (file_id, file_path) in target_file_dirs {
            let mut ver_entries = match fs::read_dir(&file_path).await {
                Ok(entries) => entries,
                Err(_) => continue,
            };

            while let Some(ver_entry) = ver_entries.next_entry().await? {
                let ver_path = ver_entry.path();
                if !ver_path.is_dir() {
                    continue;
                }
                let version = match ver_path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .and_then(|s| s.parse::<u32>().ok())
                {
                    Some(v) => v,
                    None => continue,
                };

                let mut chunk_entries = match fs::read_dir(&ver_path).await {
                    Ok(entries) => entries,
                    Err(_) => continue,
                };

                while let Some(chunk_entry) = chunk_entries.next_entry().await? {
                    let path = chunk_entry.path();
                    let file_name = match path.file_name().and_then(|n| n.to_str()) {
                        Some(n) => n,
                        None => continue,
                    };

                    // Descartar explícitamente cualquier archivo temporal (*.tmp)
                    if file_name.ends_with(".tmp") {
                        continue;
                    }

                    // 1. Archivo .meta oficial pre-calculado
                    if let Some(index_str) = file_name
                        .strip_prefix("chunk_")
                        .and_then(|s| s.strip_suffix(".meta"))
                    {
                        if let Ok(chunk_index) = index_str.parse::<u32>() {
                            let bin_path = self.chunk_path(&file_id, version, chunk_index);
                            if !bin_path.exists() {
                                continue;
                            }

                            if let Ok(content) = fs::read(&path).await {
                                if let Ok(mut meta) =
                                    serde_json::from_slice::<ChunkMetadataFile>(&content)
                                {
                                    // Detectar si el archivo binario fue modificado directamente en disco/contenedor
                                    if let Ok(bin_meta) = fs::metadata(&bin_path).await {
                                        let meta_meta = fs::metadata(&path).await.ok();
                                        let is_modified = bin_meta.len() != meta.size_bytes
                                            || match (&meta_meta, bin_meta.modified()) {
                                                (Some(mm), Ok(bm_time)) => {
                                                    match mm.modified() {
                                                        Ok(mm_time) => bm_time > mm_time,
                                                        Err(_) => false,
                                                    }
                                                }
                                                _ => false,
                                            };

                                        if is_modified {
                                            if let Ok(mut f) = File::open(&bin_path).await {
                                                let mut hasher = Sha256::new();
                                                let mut buf = vec![0u8; CHUNK_STREAM_BUFFER_SIZE];
                                                let mut ok = true;
                                                loop {
                                                    match f.read(&mut buf).await {
                                                        Ok(0) => break,
                                                        Ok(n) => hasher.update(&buf[..n]),
                                                        Err(_) => {
                                                            ok = false;
                                                            break;
                                                        }
                                                    }
                                                }
                                                if ok {
                                                    let new_hash = hex::encode(hasher.finalize());
                                                    meta.sha256_checksum = new_hash;
                                                    meta.size_bytes = bin_meta.len();
                                                    if let Ok(updated_bytes) =
                                                        serde_json::to_vec_pretty(&meta)
                                                    {
                                                        let _ = fs::write(&path, updated_bytes).await;
                                                    }
                                                }
                                            }
                                        }
                                    }

                                    results.push(common::proto::StoredChunkInfo {
                                        file_id: file_id.clone(),
                                        version,
                                        chunk_index,
                                        size_bytes: meta.size_bytes,
                                        sha256_checksum: meta.sha256_checksum,
                                    });
                                    continue;
                                }
                            }
                        }
                    }

                    // 2. Fallback resiliente: bloque .bin sin .meta correspondiente
                    if let Some(index_str) = file_name
                        .strip_prefix("chunk_")
                        .and_then(|s| s.strip_suffix(".bin"))
                    {
                        if let Ok(chunk_index) = index_str.parse::<u32>() {
                            let meta_path = self.chunk_meta_path(&file_id, version, chunk_index);
                            if !meta_path.exists() {
                                if let Ok(metadata) = fs::metadata(&path).await {
                                    let size_bytes = metadata.len();
                                    if let Ok(mut f) = File::open(&path).await {
                                        let mut hasher = Sha256::new();
                                        let mut buf = vec![0u8; CHUNK_STREAM_BUFFER_SIZE];
                                        let mut ok = true;
                                        loop {
                                            match f.read(&mut buf).await {
                                                Ok(0) => break,
                                                Ok(n) => hasher.update(&buf[..n]),
                                                Err(_) => {
                                                    ok = false;
                                                    break;
                                                }
                                            }
                                        }
                                        if ok {
                                            let hash = hex::encode(hasher.finalize());
                                            let meta = ChunkMetadataFile {
                                                sha256_checksum: hash.clone(),
                                                size_bytes,
                                            };
                                            if let Ok(meta_bytes) =
                                                serde_json::to_vec_pretty(&meta)
                                            {
                                                let _ = fs::write(&meta_path, meta_bytes).await;
                                            }
                                            results.push(common::proto::StoredChunkInfo {
                                                file_id: file_id.clone(),
                                                version,
                                                chunk_index,
                                                size_bytes,
                                                sha256_checksum: hash,
                                            });
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // Ordenar determinísticamente por (file_id, version, chunk_index)
        results.sort_by(|a, b| {
            a.file_id
                .cmp(&b.file_id)
                .then(a.version.cmp(&b.version))
                .then(a.chunk_index.cmp(&b.chunk_index))
        });

        Ok(results)
    }

    /// Cuenta la cantidad total de bloques (.bin) almacenados localmente.
    pub async fn count_stored_chunks(&self) -> u64 {
        let chunks_dir = self.storage_dir.join("chunks");
        if !chunks_dir.exists() {
            return 0;
        }

        let mut count = 0;
        let mut dirs = vec![chunks_dir];

        while let Some(current) = dirs.pop() {
            if let Ok(mut entries) = fs::read_dir(&current).await {
                while let Ok(Some(entry)) = entries.next_entry().await {
                    let path = entry.path();
                    if path.is_dir() {
                        dirs.push(path);
                    } else if path.extension().map(|e| e == "bin").unwrap_or(false) {
                        count += 1;
                    }
                }
            }
        }

        count
    }

    /// Telemetría física de almacenamiento disponible y total.
    pub fn get_disk_telemetry(&self) -> (u64, u64) {
        let disks = sysinfo::Disks::new_with_refreshed_list();
        let canonical_storage = self
            .storage_dir
            .canonicalize()
            .unwrap_or_else(|_| self.storage_dir.clone());

        // Buscar el disco que contenga la ruta de almacenamiento
        for disk in disks.list() {
            if canonical_storage.starts_with(disk.mount_point()) {
                let total = disk.total_space();
                let avail = disk.available_space();
                if total > 0 {
                    return (total, avail);
                }
            }
        }

        // Si no se encuentra correspondencia exacta, tomar el primer disco disponible
        if let Some(disk) = disks.list().first() {
            let total = disk.total_space();
            let avail = disk.available_space();
            if total > 0 {
                return (total, avail);
            }
        }

        // Fallback resiliente para entornos aislados/sandboxes/contenedores
        (10 * 1024 * 1024 * 1024, 8 * 1024 * 1024 * 1024)
    }
}

/// Sesión de subida atómica. Garantiza que si la operación se cancela
/// o falla a mitad de camino, los archivos temporales se eliminen automáticamente (RAII).
pub struct ChunkUploadSession {
    temp_path: PathBuf,
    final_path: PathBuf,
    temp_meta_path: PathBuf,
    final_meta_path: PathBuf,
    file: Option<File>,
    hasher: Sha256,
    expected_checksum: String,
    bytes_written: u64,
    committed: bool,
}

impl ChunkUploadSession {
    /// Escribe un fragmento de bytes, actualizando el hasher SHA-256 al vuelo.
    pub async fn write_bytes(&mut self, chunk: &[u8]) -> Result<(), StorageError> {
        if let Some(file) = &mut self.file {
            file.write_all(chunk).await?;
            self.hasher.update(chunk);
            self.bytes_written += chunk.len() as u64;
            Ok(())
        } else {
            Err(StorageError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "El descriptor de archivo ya fue cerrado",
            )))
        }
    }

    /// Valida el checksum SHA-256 acumulado y renombra atómicamente el archivo de datos y de metadatos a sus rutas finales.
    /// Si el checksum no coincide, elimina los archivos temporales inmediatamente.
    pub async fn commit(mut self) -> Result<(String, u64), StorageError> {
        if let Some(mut file) = self.file.take() {
            file.flush().await?;
            drop(file);
        }

        let hasher = std::mem::take(&mut self.hasher);
        let calculated_hash = hex::encode(hasher.finalize());

        if !self.expected_checksum.is_empty()
            && !calculated_hash.eq_ignore_ascii_case(&self.expected_checksum)
        {
            // Checksum adulterado o corrupto: purgar archivos temporales inmediatamente
            let _ = fs::remove_file(&self.temp_path).await;
            let _ = fs::remove_file(&self.temp_meta_path).await;
            return Err(StorageError::ChecksumMismatch {
                expected: self.expected_checksum.clone(),
                calculated: calculated_hash,
            });
        }

        // Checksum verificado o sin checksum previo requerido: escribir metadatos atómicos
        let meta = ChunkMetadataFile {
            sha256_checksum: calculated_hash.clone(),
            size_bytes: self.bytes_written,
        };
        let meta_json = serde_json::to_vec_pretty(&meta)
            .map_err(|e| StorageError::Io(std::io::Error::new(std::io::ErrorKind::Other, e)))?;
        fs::write(&self.temp_meta_path, meta_json).await?;

        // Renombrar atómicamente archivo de datos y de metadatos
        fs::rename(&self.temp_path, &self.final_path).await?;
        fs::rename(&self.temp_meta_path, &self.final_meta_path).await?;
        self.committed = true;

        Ok((calculated_hash, self.bytes_written))
    }

    /// Cancela y elimina los archivos temporales en disco explícitamente.
    pub async fn abort(mut self) -> Result<(), StorageError> {
        if let Some(file) = self.file.take() {
            drop(file);
        }
        if self.temp_path.exists() {
            let _ = fs::remove_file(&self.temp_path).await;
        }
        if self.temp_meta_path.exists() {
            let _ = fs::remove_file(&self.temp_meta_path).await;
        }
        self.committed = true;
        Ok(())
    }

    /// Ruta temporal actual en disco del archivo de datos.
    pub fn temp_path(&self) -> &Path {
        &self.temp_path
    }

    /// Ruta final esperada en disco del archivo de datos.
    pub fn final_path(&self) -> &Path {
        &self.final_path
    }

    /// Ruta temporal actual en disco del archivo de metadatos.
    pub fn temp_meta_path(&self) -> &Path {
        &self.temp_meta_path
    }

    /// Ruta final esperada en disco del archivo de metadatos.
    pub fn final_meta_path(&self) -> &Path {
        &self.final_meta_path
    }
}

impl Drop for ChunkUploadSession {
    fn drop(&mut self) {
        // Garantía RAII: si la sesión no fue commiteada con éxito, purgar archivos temporales
        if !self.committed {
            if self.temp_path.exists() {
                let _ = std::fs::remove_file(&self.temp_path);
            }
            if self.temp_meta_path.exists() {
                let _ = std::fs::remove_file(&self.temp_meta_path);
            }
        }
    }
}

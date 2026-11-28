import React, { useState, useEffect, useRef } from 'react';
import type { FileCatalogItem, FileSecurityCheck } from '../types/dfs';
import { formatBytes, formatDate } from '../lib/constants';
import {
  Folder,
  File,
  UploadCloud,
  Download,
  Trash2,
  ChevronDown,
  ChevronRight,
  RefreshCw,
  AlertCircle,
  CheckCircle2,
  Layers,
  Hash,
  Edit3,
  ShieldCheck,
  ExternalLink,
  X,
} from 'lucide-react';

export default function FileExplorer() {
  const [files, setFiles] = useState<FileCatalogItem[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [expandedFileId, setExpandedFileId] = useState<string | null>(null);

  // Subida de archivos
  const [uploadPath, setUploadPath] = useState('');
  const [selectedFile, setSelectedFile] = useState<globalThis.File | null>(null);
  const [isUploading, setIsUploading] = useState(false);
  const [uploadProgress, setUploadProgress] = useState<number | null>(null);
  const [uploadMsg, setUploadMsg] = useState<{ type: 'success' | 'error'; text: string } | null>(null);
  const fileInputRef = useRef<HTMLInputElement>(null);

  // Modal para Renombrar / Editar ruta virtual (CRUD - Update)
  const [editModalOpen, setEditModalOpen] = useState(false);
  const [editingFile, setEditingFile] = useState<{ file_id: string; virtual_path: string } | null>(null);
  const [newVirtualPath, setNewVirtualPath] = useState('');
  const [isUpdating, setIsUpdating] = useState(false);
  const [updateError, setUpdateError] = useState<string | null>(null);

  // Modal para Auditoría de Seguridad Pública (API REST CIRCL Hash Lookup)
  const [securityModalOpen, setSecurityModalOpen] = useState(false);
  const [securityLoading, setSecurityLoading] = useState(false);
  const [securityData, setSecurityData] = useState<FileSecurityCheck | null>(null);
  const [securityError, setSecurityError] = useState<string | null>(null);

  const fetchFiles = async () => {
    try {
      setLoading(true);
      const res = await fetch('/api/files');
      if (!res.ok) throw new Error(`HTTP ${res.status}: ${res.statusText}`);
      const data: FileCatalogItem[] = await res.json();
      setFiles(data);
      setError(null);
    } catch (err: any) {
      setError(err.message || 'Error al obtener la lista de archivos');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    fetchFiles();
  }, []);

  // Cierre estándar de modales con tecla Escape (modern-web-guidance: dialog)
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        setEditModalOpen(false);
        setSecurityModalOpen(false);
      }
    };
    if (editModalOpen || securityModalOpen) {
      window.addEventListener('keydown', onKeyDown);
      return () => window.removeEventListener('keydown', onKeyDown);
    }
  }, [editModalOpen, securityModalOpen]);

  const handleFileSelect = (e: React.ChangeEvent<HTMLInputElement>) => {
    if (e.target.files && e.target.files[0]) {
      const f = e.target.files[0];
      setSelectedFile(f);
      if (!uploadPath) {
        setUploadPath(`/${f.name}`);
      }
    }
  };

  const handleUploadSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!selectedFile || !uploadPath) return;

    try {
      setIsUploading(true);
      setUploadMsg(null);
      setUploadProgress(10);

      const formData = new FormData();
      formData.append('path', uploadPath.startsWith('/') ? uploadPath : `/${uploadPath}`);
      formData.append('file', selectedFile);

      setUploadProgress(50);
      const res = await fetch('/api/files', {
        method: 'POST',
        body: formData,
      });

      setUploadProgress(90);
      const result = await res.json();

      if (!res.ok) {
        throw new Error(result.error || `HTTP ${res.status}`);
      }

      setUploadProgress(100);
      setUploadMsg({
        type: 'success',
        text: `¡Archivo "${result.virtual_path}" v${result.version} subido y replicado exitosamente!`,
      });
      setSelectedFile(null);
      setUploadPath('');
      if (fileInputRef.current) fileInputRef.current.value = '';
      fetchFiles();
    } catch (err: any) {
      setUploadMsg({
        type: 'error',
        text: err.message || 'Fallo durante la subida distribuida',
      });
    } finally {
      setIsUploading(false);
      setTimeout(() => setUploadProgress(null), 1500);
    }
  };

  const handleDelete = async (fileId: string, versionNumber?: number) => {
    const isSpecificVersion = typeof versionNumber === 'number';
    const confirmPrompt = isSpecificVersion
      ? `¿Estás seguro de que deseas eliminar permanentemente la versión v${versionNumber}?`
      : '¿Estás seguro de que deseas eliminar el archivo completo y todas sus versiones de los workers?';

    if (!window.confirm(confirmPrompt)) return;

    try {
      const params = new URLSearchParams();
      params.set('file_id', fileId);
      if (isSpecificVersion) {
        params.set('version', versionNumber.toString());
      }

      const res = await fetch(`/api/files?${params.toString()}`, {
        method: 'DELETE',
      });

      const data = await res.json();
      if (!res.ok) {
        throw new Error(data.error || `Error HTTP ${res.status}`);
      }

      fetchFiles();
    } catch (err: any) {
      alert(`Error al eliminar: ${err.message}`);
    }
  };

  const openEditModal = (file: FileCatalogItem) => {
    setEditingFile({ file_id: file.file_id, virtual_path: file.virtual_path });
    setNewVirtualPath(file.virtual_path);
    setUpdateError(null);
    setEditModalOpen(true);
  };

  const handleUpdateSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!editingFile || !newVirtualPath.trim()) return;

    try {
      setIsUpdating(true);
      setUpdateError(null);

      const res = await fetch(`/api/files/${encodeURIComponent(editingFile.file_id)}`, {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ virtual_path: newVirtualPath.trim() }),
      });

      const data = await res.json();
      if (!res.ok) {
        throw new Error(data.error || `HTTP ${res.status}`);
      }

      setEditModalOpen(false);
      setEditingFile(null);
      fetchFiles();
    } catch (err: any) {
      setUpdateError(err.message || 'Error al actualizar ruta');
    } finally {
      setIsUpdating(false);
    }
  };

  const openSecurityModal = async (fileId: string, version?: number) => {
    try {
      setSecurityLoading(true);
      setSecurityError(null);
      setSecurityData(null);
      setSecurityModalOpen(true);

      const url = version
        ? `/api/files/${encodeURIComponent(fileId)}/security?version=${version}`
        : `/api/files/${encodeURIComponent(fileId)}/security`;

      const res = await fetch(url);
      const data = await res.json();

      if (!res.ok) {
        throw new Error(data.error || `HTTP ${res.status}`);
      }

      setSecurityData(data);
    } catch (err: any) {
      setSecurityError(err.message || 'Error al consultar API pública de seguridad');
    } finally {
      setSecurityLoading(false);
    }
  };

  const toggleExpand = (fileId: string) => {
    setExpandedFileId(expandedFileId === fileId ? null : fileId);
  };

  return (
    <div className="space-y-8">
      {/* Encabezado de página estilo macOS */}
      <div className="flex flex-col sm:flex-row sm:items-end justify-between gap-4">
        <div>
          <h1 className="text-2xl sm:text-[28px] font-semibold text-[#f5f5f7]">
            Explorador de Archivos
          </h1>
          <p className="text-sm text-[#86868b] mt-1">
            Almacenamiento distribuido con particionado de 64 MB, deduplicación SHA-256 y versionado inmutable.
          </p>
        </div>
        <div className="inline-flex items-center gap-2 px-3 py-1.5 rounded-full bg-white/[0.05] border border-white/[0.08] text-xs text-[#a1a1a6] tabular-nums self-start sm:self-auto">
          <Folder className="w-3.5 h-3.5 text-[#0a84ff]" />
          <span>{files.length} {files.length === 1 ? 'archivo' : 'archivos'}</span>
        </div>
      </div>

      {/* Tarjeta de Ingesta / Subida */}
      <section className="apple-glass rounded-3xl p-6 sm:p-7">
        <div className="flex items-center gap-3.5 mb-5 pb-4 border-b border-white/[0.07]">
          <div className="w-10 h-10 rounded-2xl bg-[#0a84ff]/15 border border-[#0a84ff]/25 flex items-center justify-center text-[#0a84ff]">
            <UploadCloud className="w-5 h-5" />
          </div>
          <div>
            <h2 className="text-[16px] font-semibold text-[#f5f5f7]">Subir archivo al clúster</h2>
            <p className="text-xs text-[#86868b]">
              Streaming directo multi-réplica con verificación criptográfica en tiempo real.
            </p>
          </div>
        </div>

        <form onSubmit={handleUploadSubmit} className="space-y-4">
          <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
            <div>
              <label htmlFor="dfs-upload-path" className="block text-xs font-medium text-[#a1a1a6] mb-1.5">
                Ruta virtual en DFS
              </label>
              <input
                id="dfs-upload-path"
                type="text"
                value={uploadPath}
                onChange={(e) => setUploadPath(e.target.value)}
                placeholder="/docs/reporte.pdf"
                disabled={isUploading}
                className="w-full px-3.5 py-2.5 rounded-xl bg-black/40 border border-white/[0.1] text-[#f5f5f7] text-sm focus:border-[#0a84ff] font-mono placeholder:text-[#6e6e73]"
                required
              />
            </div>

            <div>
              <label htmlFor="dfs-upload-file" className="block text-xs font-medium text-[#a1a1a6] mb-1.5">
                Archivo local
              </label>
              <input
                id="dfs-upload-file"
                ref={fileInputRef}
                type="file"
                onChange={handleFileSelect}
                disabled={isUploading}
                className="w-full px-3 py-2 rounded-xl bg-black/40 border border-white/[0.1] text-[#a1a1a6] text-sm file:mr-3 file:py-1.5 file:px-3.5 file:rounded-lg file:border-0 file:text-xs file:font-medium file:bg-[#0a84ff]/15 file:text-[#2997ff] hover:file:bg-[#0a84ff]/25 cursor-pointer"
                required
              />
            </div>
          </div>

          {/* Barra de progreso */}
          {uploadProgress !== null && (
            <div className="w-full bg-white/[0.06] rounded-full h-1.5 overflow-hidden">
              <div
                className="bg-[#0a84ff] h-1.5 rounded-full transition-all duration-300"
                style={{ width: `${uploadProgress}%` }}
              />
            </div>
          )}

          {uploadMsg && (
            <div
              role="status"
              className={`p-3.5 rounded-2xl text-xs flex items-center gap-2.5 border ${
                uploadMsg.type === 'success'
                  ? 'bg-[#30d158]/10 border-[#30d158]/25 text-[#30d158]'
                  : 'bg-[#ff453a]/10 border-[#ff453a]/25 text-[#ff453a]'
              }`}
            >
              {uploadMsg.type === 'success' ? (
                <CheckCircle2 className="w-4 h-4 flex-shrink-0" />
              ) : (
                <AlertCircle className="w-4 h-4 flex-shrink-0" />
              )}
              <span className="text-[#f5f5f7]">{uploadMsg.text}</span>
            </div>
          )}

          <div className="flex justify-end pt-1">
            <button
              type="submit"
              disabled={isUploading || !selectedFile || !uploadPath}
              className="px-5 py-2.5 rounded-full bg-[#0a84ff] hover:bg-[#2997ff] text-white font-medium text-xs sm:text-[13px] flex items-center gap-2 disabled:opacity-40 disabled:cursor-not-allowed"
            >
              <UploadCloud className={`w-4 h-4 ${isUploading ? 'animate-bounce' : ''}`} />
              <span>{isUploading ? 'Particionando y replicando...' : 'Subir al clúster'}</span>
            </button>
          </div>
        </form>
      </section>

      {/* Catálogo de Archivos */}
      <section className="apple-glass rounded-3xl overflow-hidden">
        <div className="px-6 py-5 border-b border-white/[0.07] flex items-center justify-between gap-4">
          <div>
            <h2 className="text-[16px] font-semibold text-[#f5f5f7]">
              Catálogo Virtual
            </h2>
            <p className="text-xs text-[#86868b] mt-0.5">
              Explora versiones inmutables, renombra rutas o verifica hashes en CIRCL.
            </p>
          </div>

          <button
            onClick={fetchFiles}
            disabled={loading}
            className="flex items-center gap-1.5 px-3.5 py-1.5 rounded-full bg-white/[0.07] hover:bg-white/[0.12] text-[#f5f5f7] text-xs font-medium border border-white/[0.09]"
          >
            <RefreshCw className={`w-3.5 h-3.5 ${loading ? 'animate-spin text-[#0a84ff]' : 'text-[#a1a1a6]'}`} />
            <span>Actualizar</span>
          </button>
        </div>

        {error && (
          <div className="m-5 p-3.5 rounded-2xl bg-[#ff453a]/10 border border-[#ff453a]/25 text-[#ff453a] text-xs flex items-center gap-2">
            <AlertCircle className="w-4 h-4 flex-shrink-0" />
            <span>{error}</span>
          </div>
        )}

        <div className="divide-y divide-white/[0.06]">
          {files.length > 0 ? (
            files.map((file) => {
              const isExpanded = expandedFileId === file.file_id;
              return (
                <div key={file.file_id} className="transition-colors">
                  {/* Fila del archivo */}
                  <div className="px-5 sm:px-6 py-4 flex items-center justify-between gap-4 hover:bg-white/[0.03] transition-colors">
                    <button
                      type="button"
                      onClick={() => toggleExpand(file.file_id)}
                      aria-expanded={isExpanded}
                      className="flex items-center gap-3.5 flex-1 min-w-0 text-left"
                    >
                      <span className="text-[#86868b]">
                        {isExpanded ? (
                          <ChevronDown className="w-4 h-4 text-[#0a84ff]" />
                        ) : (
                          <ChevronRight className="w-4 h-4" />
                        )}
                      </span>
                      <div className="w-9 h-9 rounded-xl bg-white/[0.06] border border-white/[0.08] flex items-center justify-center text-[#2997ff] flex-shrink-0">
                        <File className="w-4 h-4" />
                      </div>
                      <div className="min-w-0 flex-1">
                        <div className="font-medium text-[#f5f5f7] font-mono text-sm truncate">
                          {file.virtual_path}
                        </div>
                        <div className="text-xs text-[#86868b] flex items-center flex-wrap gap-x-2.5 gap-y-0.5 mt-0.5 tabular-nums">
                          <span>{formatBytes(file.total_size_bytes)}</span>
                          <span>&middot;</span>
                          <span>v{file.current_version} ({file.total_versions} {file.total_versions === 1 ? 'versión' : 'versiones'})</span>
                          <span>&middot;</span>
                          <span>{formatDate(file.created_at)}</span>
                        </div>
                      </div>
                    </button>

                    <div className="flex items-center gap-1.5 flex-shrink-0">
                      <button
                        type="button"
                        onClick={() => openSecurityModal(file.file_id)}
                        title="Verificar Hash en API Pública CIRCL Threat Intel"
                        className="px-3 py-1.5 rounded-full bg-[#30d158]/12 hover:bg-[#30d158]/20 text-[#30d158] border border-[#30d158]/25 flex items-center gap-1.5 text-xs font-medium"
                      >
                        <ShieldCheck className="w-3.5 h-3.5" />
                        <span className="hidden sm:inline">CIRCL</span>
                      </button>

                      <button
                        type="button"
                        onClick={() => openEditModal(file)}
                        title="Renombrar ruta virtual"
                        aria-label={`Renombrar ${file.virtual_path}`}
                        className="p-2 rounded-full bg-white/[0.05] hover:bg-[#ff9f0a]/15 text-[#a1a1a6] hover:text-[#ff9f0a] border border-white/[0.08]"
                      >
                        <Edit3 className="w-3.5 h-3.5" />
                      </button>

                      <a
                        href={`/api/files/${file.file_id}/download`}
                        title="Descargar versión actual"
                        aria-label={`Descargar ${file.virtual_path}`}
                        className="p-2 rounded-full bg-white/[0.05] hover:bg-[#0a84ff]/15 text-[#a1a1a6] hover:text-[#2997ff] border border-white/[0.08]"
                      >
                        <Download className="w-3.5 h-3.5" />
                      </a>

                      <button
                        type="button"
                        onClick={() => handleDelete(file.file_id)}
                        title="Eliminar archivo y todas sus versiones"
                        aria-label={`Eliminar ${file.virtual_path}`}
                        className="p-2 rounded-full bg-white/[0.05] hover:bg-[#ff453a]/15 text-[#a1a1a6] hover:text-[#ff453a] border border-white/[0.08]"
                      >
                        <Trash2 className="w-3.5 h-3.5" />
                      </button>
                    </div>
                  </div>

                  {/* Panel expandible de versiones */}
                  {isExpanded && file.versions && (
                    <div className="px-6 py-4 bg-black/30 border-t border-white/[0.06]">
                      <div className="text-[11px] font-semibold uppercase tracking-wider text-[#86868b] mb-3 flex items-center gap-1.5">
                        <Layers className="w-3.5 h-3.5 text-[#0a84ff]" />
                        <span>Historial de versiones</span>
                      </div>

                      <div className="space-y-2">
                        {file.versions.map((ver) => (
                          <div
                            key={ver.version_number}
                            className="p-3.5 rounded-2xl apple-glass-subtle flex flex-col sm:flex-row sm:items-center justify-between gap-3 text-xs font-mono"
                          >
                            <div className="space-y-1 min-w-0">
                              <div className="flex items-center gap-2.5 tabular-nums">
                                <span className="px-2 py-0.5 rounded-full bg-[#0a84ff]/15 text-[#2997ff] font-semibold border border-[#0a84ff]/25">
                                  v{ver.version_number}
                                </span>
                                <span className="text-[#f5f5f7] font-medium">
                                  {formatBytes(ver.total_size_bytes)}
                                </span>
                                <span className="text-[#86868b] font-sans">
                                  &middot; {ver.replicas_count} réplicas confirmadas
                                </span>
                              </div>
                              <div className="text-[#86868b] flex items-center gap-1.5 text-[11px] truncate max-w-lg">
                                <Hash className="w-3 h-3 text-[#6e6e73] flex-shrink-0" />
                                <span className="truncate">{ver.sha256_digest}</span>
                              </div>
                            </div>

                            <div className="flex items-center gap-2 flex-shrink-0 font-sans">
                              <button
                                type="button"
                                onClick={() => openSecurityModal(file.file_id, ver.version_number)}
                                className="px-3 py-1.5 rounded-full bg-white/[0.06] hover:bg-[#30d158]/15 text-[#d1d1d6] hover:text-[#30d158] border border-white/[0.08] flex items-center gap-1.5 text-xs"
                              >
                                <ShieldCheck className="w-3.5 h-3.5 text-[#30d158]" />
                                <span>Verificar</span>
                              </button>

                              <a
                                href={`/api/files/${file.file_id}/download?version=${ver.version_number}`}
                                className="px-3.5 py-1.5 rounded-full bg-white/[0.08] hover:bg-[#0a84ff]/20 text-[#f5f5f7] hover:text-[#2997ff] border border-white/[0.1] flex items-center gap-1.5 font-medium text-xs"
                              >
                                <Download className="w-3.5 h-3.5" />
                                <span>Descargar</span>
                              </a>

                              <button
                                type="button"
                                onClick={() => handleDelete(file.file_id, ver.version_number)}
                                title={`Eliminar v${ver.version_number}`}
                                aria-label={`Eliminar versión ${ver.version_number}`}
                                className="p-1.5 rounded-full bg-white/[0.05] hover:bg-[#ff453a]/15 text-[#86868b] hover:text-[#ff453a] border border-white/[0.08]"
                              >
                                <Trash2 className="w-3.5 h-3.5" />
                              </button>
                            </div>
                          </div>
                        ))}
                      </div>
                    </div>
                  )}
                </div>
              );
            })
          ) : (
            <div className="py-14 text-center text-[#86868b] text-sm">
              {loading ? (
                <div className="flex items-center justify-center gap-2">
                  <RefreshCw className="w-4 h-4 animate-spin text-[#0a84ff]" />
                  <span>Cargando archivos del catálogo...</span>
                </div>
              ) : (
                'No hay archivos en el sistema. Sube el primero usando el panel superior.'
              )}
            </div>
          )}
        </div>
      </section>

      {/* Modal: Renombrar Ruta Virtual */}
      {editModalOpen && editingFile && (
        <div
          role="dialog"
          aria-modal="true"
          aria-labelledby="edit-modal-title"
          onClick={(e) => {
            if (e.target === e.currentTarget) setEditModalOpen(false);
          }}
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/65 backdrop-blur-md p-4"
        >
          <div className="apple-modal-panel animate-apple-modal rounded-3xl w-full max-w-md p-6 relative">
            <button
              type="button"
              onClick={() => setEditModalOpen(false)}
              aria-label="Cerrar diálogo"
              className="absolute top-4 right-4 p-1.5 rounded-full bg-white/[0.06] hover:bg-white/[0.12] text-[#a1a1a6] hover:text-white"
            >
              <X className="w-4 h-4" />
            </button>

            <div className="flex items-center gap-2.5 text-[#f5f5f7] font-semibold text-base mb-1">
              <div className="w-8 h-8 rounded-xl bg-[#ff9f0a]/15 text-[#ff9f0a] flex items-center justify-center">
                <Edit3 className="w-4 h-4" />
              </div>
              <h3 id="edit-modal-title">Renombrar ruta virtual</h3>
            </div>
            <p className="text-xs text-[#86868b] mb-5">
              Actualiza la ruta lógica conservando el historial de versiones y los bloques físicos.
            </p>

            <form onSubmit={handleUpdateSubmit} className="space-y-4">
              <div>
                <label htmlFor="new-virtual-path" className="block text-xs font-medium text-[#a1a1a6] mb-1.5">
                  Nueva ruta virtual
                </label>
                <input
                  id="new-virtual-path"
                  type="text"
                  value={newVirtualPath}
                  onChange={(e) => setNewVirtualPath(e.target.value)}
                  placeholder="/nueva/ruta/archivo.ext"
                  disabled={isUpdating}
                  className="w-full px-3.5 py-2.5 rounded-xl bg-black/45 border border-white/[0.12] text-[#f5f5f7] text-sm focus:border-[#0a84ff] font-mono"
                  required
                />
              </div>

              {updateError && (
                <div className="p-3 rounded-2xl bg-[#ff453a]/10 border border-[#ff453a]/25 text-[#ff453a] text-xs flex items-center gap-2">
                  <AlertCircle className="w-4 h-4 flex-shrink-0" />
                  <span>{updateError}</span>
                </div>
              )}

              <div className="flex justify-end gap-2.5 pt-2">
                <button
                  type="button"
                  onClick={() => setEditModalOpen(false)}
                  className="px-4 py-2 rounded-full bg-white/[0.08] hover:bg-white/[0.14] text-[#f5f5f7] text-xs font-medium"
                >
                  Cancelar
                </button>
                <button
                  type="submit"
                  disabled={isUpdating || !newVirtualPath.trim()}
                  className="px-5 py-2 rounded-full bg-[#0a84ff] hover:bg-[#2997ff] text-white font-medium text-xs disabled:opacity-40"
                >
                  {isUpdating ? 'Guardando...' : 'Guardar cambios'}
                </button>
              </div>
            </form>
          </div>
        </div>
      )}

      {/* Modal: Auditoría de Seguridad Pública (CIRCL) */}
      {securityModalOpen && (
        <div
          role="dialog"
          aria-modal="true"
          aria-labelledby="security-modal-title"
          onClick={(e) => {
            if (e.target === e.currentTarget) setSecurityModalOpen(false);
          }}
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/65 backdrop-blur-md p-4"
        >
          <div className="apple-modal-panel animate-apple-modal rounded-3xl w-full max-w-lg p-6 relative">
            <button
              type="button"
              onClick={() => setSecurityModalOpen(false)}
              aria-label="Cerrar diálogo"
              className="absolute top-4 right-4 p-1.5 rounded-full bg-white/[0.06] hover:bg-white/[0.12] text-[#a1a1a6] hover:text-white"
            >
              <X className="w-4 h-4" />
            </button>

            <div className="flex items-center gap-2.5 text-[#f5f5f7] font-semibold text-base mb-1">
              <div className="w-8 h-8 rounded-xl bg-[#30d158]/15 text-[#30d158] flex items-center justify-center">
                <ShieldCheck className="w-4 h-4" />
              </div>
              <h3 id="security-modal-title">Auditoría de Seguridad (CIRCL)</h3>
            </div>
            <p className="text-xs text-[#86868b] mb-5">
              Verificación del hash SHA-256 contra la base pública CIRCL Hash Lookup.
            </p>

            {securityLoading ? (
              <div className="py-8 text-center text-[#a1a1a6] flex items-center justify-center gap-2 text-sm">
                <RefreshCw className="w-4 h-4 animate-spin text-[#0a84ff]" />
                <span>Consultando base de datos CIRCL...</span>
              </div>
            ) : securityError ? (
              <div className="p-3.5 rounded-2xl bg-[#ff453a]/10 border border-[#ff453a]/25 text-[#ff453a] text-xs flex items-center gap-2">
                <AlertCircle className="w-4 h-4 flex-shrink-0" />
                <span>{securityError}</span>
              </div>
            ) : securityData ? (
              <div className="space-y-4 text-xs font-mono">
                <div className="p-4 rounded-2xl bg-black/40 border border-white/[0.08] space-y-2.5">
                  <div className="flex justify-between items-center pb-2.5 border-b border-white/[0.06]">
                    <span className="text-[#86868b] font-sans">Servicio</span>
                    <span className="text-[#30d158] font-medium font-sans text-right">
                      {securityData.public_api_service}
                    </span>
                  </div>

                  <div className="flex justify-between items-center gap-3">
                    <span className="text-[#86868b] font-sans">Archivo</span>
                    <span className="text-[#f5f5f7] truncate">{securityData.virtual_path}</span>
                  </div>

                  <div className="flex justify-between items-center">
                    <span className="text-[#86868b] font-sans">Estado</span>
                    <span className="px-2.5 py-0.5 rounded-full bg-[#30d158]/15 text-[#30d158] font-semibold border border-[#30d158]/25">
                      {securityData.threat_level} ({securityData.verification_status})
                    </span>
                  </div>

                  <div className="pt-1">
                    <span className="text-[#86868b] font-sans block mb-1.5">Digest SHA-256</span>
                    <span className="text-[#d1d1d6] text-[11px] break-all block bg-white/[0.04] p-2.5 rounded-xl border border-white/[0.07]">
                      {securityData.sha256_digest}
                    </span>
                  </div>
                </div>

                <div className="p-3.5 rounded-2xl bg-[#30d158]/10 border border-[#30d158]/25 flex items-start gap-2.5 text-xs font-sans">
                  <CheckCircle2 className="w-4 h-4 text-[#30d158] flex-shrink-0 mt-0.5" />
                  <div>
                    <p className="font-semibold text-[#f5f5f7]">Resultado de la verificación</p>
                    <p className="text-[#a1a1a6] text-xs mt-0.5">{securityData.description}</p>
                  </div>
                </div>

                <div className="pt-1 flex justify-between items-center font-sans">
                  <a
                    href={securityData.public_api_endpoint}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="inline-flex items-center gap-1.5 text-xs text-[#2997ff] hover:underline"
                  >
                    <span>Ver registro en CIRCL</span>
                    <ExternalLink className="w-3.5 h-3.5" />
                  </a>

                  <button
                    type="button"
                    onClick={() => setSecurityModalOpen(false)}
                    className="px-4 py-2 rounded-full bg-white/[0.08] hover:bg-white/[0.14] text-[#f5f5f7] text-xs font-medium"
                  >
                    Cerrar
                  </button>
                </div>
              </div>
            ) : null}
          </div>
        </div>
      )}
    </div>
  );
}

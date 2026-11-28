import React, { useState, useEffect } from 'react';
import type { ClusterStatus, ClusterGeolocation } from '../types/dfs';
import { formatBytes } from '../lib/constants';
import {
  Activity,
  HardDrive,
  Server,
  AlertTriangle,
  CheckCircle2,
  XCircle,
  RefreshCw,
  Clock,
  Layers,
  FileText,
  Trash2,
  PlusCircle,
  RotateCcw,
  UserMinus,
  Globe,
  Terminal,
  Copy,
  Check,
  X,
} from 'lucide-react';

export default function ClusterDashboard() {
  const [data, setData] = useState<ClusterStatus | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [lastRefreshed, setLastRefreshed] = useState<Date | null>(null);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [isMounted, setIsMounted] = useState(false);

  // Geolocalización pública de la red
  const [geoData, setGeoData] = useState<ClusterGeolocation | null>(null);

  // Modal para Emparejar Nuevo Nodo
  const [pairModalOpen, setPairModalOpen] = useState(false);
  const [copiedCmd, setCopiedCmd] = useState<string | null>(null);

  // Acciones en nodos
  const [actionMsg, setActionMsg] = useState<{ type: 'success' | 'error'; text: string } | null>(null);
  const [nodeActionLoading, setNodeActionLoading] = useState<string | null>(null);

  useEffect(() => {
    setIsMounted(true);
  }, []);

  // Cierre estándar de modal con Escape (modern-web-guidance: dialog)
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') setPairModalOpen(false);
    };
    if (pairModalOpen) {
      window.addEventListener('keydown', onKeyDown);
      return () => window.removeEventListener('keydown', onKeyDown);
    }
  }, [pairModalOpen]);

  const fetchStatus = async () => {
    try {
      setLoading(true);
      const res = await fetch('/api/cluster/status');
      if (!res.ok) {
        throw new Error(`HTTP ${res.status}: ${res.statusText}`);
      }
      const json: ClusterStatus = await res.json();
      setData(json);
      setError(null);
      setLastRefreshed(new Date());
    } catch (err: any) {
      setError(err.message || 'Error al conectar con el orquestador');
    } finally {
      setLoading(false);
    }
  };

  const fetchGeo = async () => {
    try {
      const res = await fetch('/api/cluster/geolocation');
      if (res.ok) {
        const json = await res.json();
        setGeoData(json);
      }
    } catch {
      // Ignorar fallo de geolocalización
    }
  };

  useEffect(() => {
    fetchStatus();
    fetchGeo();
    if (!autoRefresh) return;
    const interval = setInterval(fetchStatus, 3000);
    return () => clearInterval(interval);
  }, [autoRefresh]);

  const handleSyncNode = async (nodeId: string) => {
    try {
      setNodeActionLoading(nodeId);
      setActionMsg(null);

      const res = await fetch(`/api/cluster/nodes/${encodeURIComponent(nodeId)}/sync`, {
        method: 'POST',
      });
      const result = await res.json();

      if (!res.ok) {
        throw new Error(result.error || `HTTP ${res.status}`);
      }

      setActionMsg({
        type: 'success',
        text: `Nodo ${nodeId.slice(0, 8)}... sincronizado (${result.report.total_reported_chunks} bloques inspeccionados).`,
      });
      fetchStatus();
    } catch (err: any) {
      setActionMsg({
        type: 'error',
        text: err.message || 'Fallo al sincronizar disco del nodo',
      });
    } finally {
      setNodeActionLoading(null);
    }
  };

  const handleRetireNode = async (nodeId: string) => {
    if (!window.confirm('¿Estás seguro de retirar este nodo? Se marcará como DRAINING y el sistema auto-recuperará sus réplicas en otros nodos sanos.')) {
      return;
    }

    try {
      setNodeActionLoading(nodeId);
      setActionMsg(null);

      const res = await fetch(`/api/cluster/nodes/${encodeURIComponent(nodeId)}/retire`, {
        method: 'POST',
      });
      const result = await res.json();

      if (!res.ok) {
        throw new Error(result.error || `HTTP ${res.status}`);
      }

      setActionMsg({
        type: 'success',
        text: `Nodo ${nodeId.slice(0, 8)}... retirado a DRAINING. Réplicas en reubicación automática.`,
      });
      fetchStatus();
    } catch (err: any) {
      setActionMsg({
        type: 'error',
        text: err.message || 'Fallo al retirar nodo',
      });
    } finally {
      setNodeActionLoading(null);
    }
  };

  const copyToClipboard = (text: string, id: string) => {
    navigator.clipboard.writeText(text);
    setCopiedCmd(id);
    setTimeout(() => setCopiedCmd(null), 2000);
  };

  const getHealthBadge = (health: string) => {
    switch (health) {
      case 'HEALTHY':
        return (
          <div className="inline-flex items-center gap-1.5 px-3 py-1 rounded-full text-xs font-semibold bg-[#30d158]/15 text-[#30d158] border border-[#30d158]/30">
            <CheckCircle2 className="w-3.5 h-3.5" />
            <span>Saludable</span>
          </div>
        );
      case 'DEGRADED':
        return (
          <div className="inline-flex items-center gap-1.5 px-3 py-1 rounded-full text-xs font-semibold bg-[#ff9f0a]/15 text-[#ff9f0a] border border-[#ff9f0a]/30">
            <AlertTriangle className="w-3.5 h-3.5" />
            <span>Degradado</span>
          </div>
        );
      case 'CRITICAL':
      default:
        return (
          <div className="inline-flex items-center gap-1.5 px-3 py-1 rounded-full text-xs font-semibold bg-[#ff453a]/15 text-[#ff453a] border border-[#ff453a]/30">
            <XCircle className="w-3.5 h-3.5" />
            <span>Crítico</span>
          </div>
        );
    }
  };

  return (
    <div className="space-y-8">
      {/* Encabezado y barra de control */}
      <div className="flex flex-col md:flex-row md:items-end justify-between gap-4">
        <div>
          <h1 className="text-2xl sm:text-[28px] font-semibold text-[#f5f5f7] flex items-center gap-2.5">
            <Activity className="w-6 h-6 text-[#0a84ff]" />
            <span>Estado del Clúster</span>
          </h1>
          <p className="text-sm text-[#86868b] mt-1 flex items-center gap-2.5 flex-wrap">
            <span>Telemetría en vivo de nodos workers, capacidad agregada y quórum.</span>
            {geoData && (
              <span className="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[11px] bg-white/[0.06] text-[#d1d1d6] border border-white/[0.08]">
                <Globe className="w-3 h-3 text-[#0a84ff]" />
                <span>{geoData.city ? `${geoData.city}, ${geoData.country}` : geoData.country}</span>
              </span>
            )}
          </p>
        </div>

        <div className="flex items-center flex-wrap gap-2.5">
          <button
            type="button"
            onClick={() => setPairModalOpen(true)}
            className="flex items-center gap-1.5 px-4 py-2 rounded-full bg-[#0a84ff] hover:bg-[#2997ff] text-white text-xs font-medium"
          >
            <PlusCircle className="w-3.5 h-3.5" />
            <span>Emparejar nodo</span>
          </button>

          <label className="flex items-center gap-2 text-xs text-[#a1a1a6] cursor-pointer bg-white/[0.05] hover:bg-white/[0.08] px-3.5 py-2 rounded-full border border-white/[0.08] transition-colors">
            <input
              type="checkbox"
              checked={autoRefresh}
              onChange={(e) => setAutoRefresh(e.target.checked)}
              className="rounded accent-[#0a84ff]"
            />
            <span>Auto (3s)</span>
          </label>

          <button
            type="button"
            onClick={fetchStatus}
            disabled={loading}
            className="flex items-center gap-1.5 px-3.5 py-2 rounded-full bg-white/[0.07] hover:bg-white/[0.12] text-[#f5f5f7] text-xs font-medium border border-white/[0.09]"
          >
            <RefreshCw className={`w-3.5 h-3.5 ${loading ? 'animate-spin text-[#0a84ff]' : 'text-[#a1a1a6]'}`} />
            <span>Actualizar</span>
          </button>
        </div>
      </div>

      {actionMsg && (
        <div
          role="status"
          className={`p-3.5 rounded-2xl text-xs flex items-center gap-2.5 border ${
            actionMsg.type === 'success'
              ? 'bg-[#30d158]/10 border-[#30d158]/25 text-[#30d158]'
              : 'bg-[#ff453a]/10 border-[#ff453a]/25 text-[#ff453a]'
          }`}
        >
          {actionMsg.type === 'success' ? (
            <CheckCircle2 className="w-4 h-4 flex-shrink-0" />
          ) : (
            <AlertTriangle className="w-4 h-4 flex-shrink-0" />
          )}
          <span className="text-[#f5f5f7]">{actionMsg.text}</span>
        </div>
      )}

      {error && (
        <div className="p-4 rounded-2xl bg-[#ff453a]/10 border border-[#ff453a]/25 text-[#ff453a] text-sm flex items-center gap-3">
          <AlertTriangle className="w-5 h-5 flex-shrink-0" />
          <div className="flex-1">
            <p className="font-semibold text-[#f5f5f7]">Error al obtener diagnóstico del clúster</p>
            <p className="text-xs text-[#ff453a] mt-0.5">{error}</p>
          </div>
        </div>
      )}

      {/* Tarjetas de Métricas */}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
        {/* Salud */}
        <div className="apple-glass p-5 rounded-3xl flex flex-col justify-between">
          <div className="flex items-center justify-between">
            <span className="text-xs font-medium text-[#86868b]">Salud operativa</span>
            <Server className="w-4 h-4 text-[#0a84ff]" />
          </div>
          <div className="my-3.5">
            {data ? getHealthBadge(data.cluster_health) : <div className="h-6 w-24 bg-white/[0.08] animate-pulse rounded-full" />}
          </div>
          <p className="text-[11px] text-[#86868b] tabular-nums">
            Actualizado: {isMounted && lastRefreshed ? lastRefreshed.toLocaleTimeString() : 'Sincronizando...'}
          </p>
        </div>

        {/* Capacidad */}
        <div className="apple-glass p-5 rounded-3xl flex flex-col justify-between">
          <div className="flex items-center justify-between">
            <span className="text-xs font-medium text-[#86868b]">Capacidad agregada</span>
            <HardDrive className="w-4 h-4 text-[#0a84ff]" />
          </div>
          <div className="my-3">
            <div className="flex items-baseline gap-1.5 tabular-nums">
              <span className="text-2xl font-semibold text-[#f5f5f7]">
                {data ? formatBytes(data.capacity.used_capacity_bytes) : '---'}
              </span>
              <span className="text-xs text-[#86868b]">
                / {data ? formatBytes(data.capacity.total_capacity_bytes) : '---'}
              </span>
            </div>
            <div className="w-full bg-white/[0.08] rounded-full h-1.5 mt-2.5 overflow-hidden">
              <div
                className="bg-[#0a84ff] h-1.5 rounded-full transition-all duration-500"
                style={{ width: `${Math.min(data?.capacity.used_pct || 0, 100)}%` }}
              />
            </div>
          </div>
          <p className="text-[11px] text-[#86868b] tabular-nums">
            {data ? `${data.capacity.used_pct.toFixed(1)}% ocupado (${formatBytes(data.capacity.available_capacity_bytes)} libres)` : 'Calculando...'}
          </p>
        </div>

        {/* Catálogo */}
        <div className="apple-glass p-5 rounded-3xl flex flex-col justify-between">
          <div className="flex items-center justify-between">
            <span className="text-xs font-medium text-[#86868b]">Archivos y versiones</span>
            <FileText className="w-4 h-4 text-[#0a84ff]" />
          </div>
          <div className="my-3 flex items-baseline gap-2.5 tabular-nums">
            <span className="text-2xl font-semibold text-[#f5f5f7]">
              {data ? data.catalog.total_files : '0'}
            </span>
            <span className="text-xs text-[#86868b]">
              ({data ? data.catalog.total_versions : '0'} versiones)
            </span>
          </div>
          <p className="text-[11px] text-[#86868b] flex items-center gap-1.5 tabular-nums">
            <Layers className="w-3.5 h-3.5 text-[#0a84ff]" />
            <span>Factor de replicación: {data?.catalog.replication_factor ?? 2}</span>
          </p>
        </div>

        {/* Bloques Físicos */}
        <div className="apple-glass p-5 rounded-3xl flex flex-col justify-between">
          <div className="flex items-center justify-between">
            <span className="text-xs font-medium text-[#86868b]">Bloques físicos</span>
            <Layers className="w-4 h-4 text-[#0a84ff]" />
          </div>
          <div className="my-3 flex items-baseline gap-2.5 tabular-nums">
            <span className="text-2xl font-semibold text-[#f5f5f7]">
              {data ? data.catalog.committed_chunk_replicas : '0'}
            </span>
            <span className="text-xs text-[#86868b]">réplicas activas</span>
          </div>
          <p className="text-[11px] text-[#86868b] flex items-center gap-1.5 tabular-nums">
            <Trash2 className="w-3.5 h-3.5 text-[#ff9f0a]" />
            <span>{data?.catalog.pending_purges ?? 0} purgas en cola</span>
          </p>
        </div>
      </div>

      {/* Tabla de Workers */}
      <section className="apple-glass rounded-3xl overflow-hidden">
        <div className="px-6 py-5 border-b border-white/[0.07] flex items-center justify-between gap-4">
          <div>
            <h2 className="text-[16px] font-semibold text-[#f5f5f7]">
              Nodos Workers
            </h2>
            <p className="text-xs text-[#86868b] mt-0.5">
              Audita el inventario físico o retira nodos con evacuación automática de réplicas.
            </p>
          </div>
          <span className="text-xs font-medium text-[#a1a1a6] bg-white/[0.06] border border-white/[0.08] px-3 py-1 rounded-full tabular-nums">
            {data?.nodes.length || 0} nodos
          </span>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse text-sm">
            <thead>
              <tr className="border-b border-white/[0.07] bg-white/[0.02] text-[11px] font-medium text-[#86868b] uppercase tracking-wider">
                <th className="py-3.5 px-5">Nodo</th>
                <th className="py-3.5 px-4">Dirección</th>
                <th className="py-3.5 px-4">Estado</th>
                <th className="py-3.5 px-4">Disco total</th>
                <th className="py-3.5 px-4">Libre</th>
                <th className="py-3.5 px-4">Uso</th>
                <th className="py-3.5 px-4">Latido</th>
                <th className="py-3.5 px-5 text-right">Acciones</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-white/[0.06]">
              {data && data.nodes.length > 0 ? (
                data.nodes.map((node) => {
                  const isHealthy = node.is_active && node.status === 'HEALTHY';
                  const isDraining = node.status === 'DRAINING';
                  const isLoading = nodeActionLoading === node.node_id;

                  return (
                    <tr key={node.node_id} className="hover:bg-white/[0.03] transition-colors">
                      <td className="py-3.5 px-5">
                        <div className="font-medium text-[#f5f5f7]">{node.hostname}</div>
                        <div className="text-[11px] font-mono text-[#86868b] truncate max-w-[160px]">
                          {node.node_id}
                        </div>
                      </td>
                      <td className="py-3.5 px-4 font-mono text-xs text-[#d1d1d6]">
                        {node.network_address}
                      </td>
                      <td className="py-3.5 px-4">
                        {isHealthy ? (
                          <span className="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-xs font-medium bg-[#30d158]/15 text-[#30d158] border border-[#30d158]/25">
                            <span className="w-1.5 h-1.5 rounded-full bg-[#30d158] animate-pulse" />
                            HEALTHY
                          </span>
                        ) : isDraining ? (
                          <span className="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-xs font-medium bg-[#ff9f0a]/15 text-[#ff9f0a] border border-[#ff9f0a]/25">
                            <span className="w-1.5 h-1.5 rounded-full bg-[#ff9f0a]" />
                            DRAINING
                          </span>
                        ) : (
                          <span className="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-xs font-medium bg-[#ff453a]/15 text-[#ff453a] border border-[#ff453a]/25">
                            <span className="w-1.5 h-1.5 rounded-full bg-[#ff453a]" />
                            {node.status}
                          </span>
                        )}
                      </td>
                      <td className="py-3.5 px-4 text-[#d1d1d6] font-mono text-xs tabular-nums">
                        {formatBytes(node.total_disk_bytes)}
                      </td>
                      <td className="py-3.5 px-4 text-[#30d158] font-mono text-xs tabular-nums">
                        {formatBytes(node.available_disk_bytes)}
                      </td>
                      <td className="py-3.5 px-4">
                        <div className="flex items-center gap-2 tabular-nums">
                          <div className="w-20 bg-white/[0.08] rounded-full h-1.5 overflow-hidden">
                            <div
                              className={`h-1.5 rounded-full ${
                                (node.usage_pct ?? 0) > 85 ? 'bg-[#ff453a]' : 'bg-[#0a84ff]'
                              }`}
                              style={{ width: `${Math.min(node.usage_pct ?? 0, 100)}%` }}
                            />
                          </div>
                          <span className="text-xs font-mono text-[#a1a1a6]">
                            {(node.usage_pct ?? 0).toFixed(1)}%
                          </span>
                        </div>
                      </td>
                      <td className="py-3.5 px-4 text-xs font-mono text-[#86868b] tabular-nums">
                        <div className="flex items-center gap-1.5">
                          <Clock className="w-3.5 h-3.5 text-[#6e6e73]" />
                          <span>hace {node.seconds_since_last_heartbeat}s</span>
                        </div>
                      </td>
                      <td className="py-3.5 px-5 text-right">
                        <div className="flex items-center justify-end gap-1.5">
                          <button
                            type="button"
                            onClick={() => handleSyncNode(node.node_id)}
                            disabled={isLoading}
                            title="Auditar inventario físico"
                            aria-label={`Sincronizar nodo ${node.hostname}`}
                            className="p-2 rounded-full bg-white/[0.05] hover:bg-[#0a84ff]/15 text-[#a1a1a6] hover:text-[#2997ff] border border-white/[0.08] disabled:opacity-40"
                          >
                            <RotateCcw className={`w-3.5 h-3.5 ${isLoading ? 'animate-spin text-[#0a84ff]' : ''}`} />
                          </button>

                          {node.status !== 'DRAINING' && (
                            <button
                              type="button"
                              onClick={() => handleRetireNode(node.node_id)}
                              disabled={isLoading}
                              title="Retirar nodo (DRAINING)"
                              aria-label={`Retirar nodo ${node.hostname}`}
                              className="p-2 rounded-full bg-white/[0.05] hover:bg-[#ff9f0a]/15 text-[#a1a1a6] hover:text-[#ff9f0a] border border-white/[0.08] disabled:opacity-40"
                            >
                              <UserMinus className="w-3.5 h-3.5" />
                            </button>
                          )}
                        </div>
                      </td>
                    </tr>
                  );
                })
              ) : (
                <tr>
                  <td colSpan={8} className="py-12 text-center text-[#86868b] text-sm">
                    {loading ? 'Consultando nodos workers...' : 'No hay workers registrados o disponibles.'}
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </section>

      {/* Modal: Emparejar Nuevo Nodo */}
      {pairModalOpen && (
        <div
          role="dialog"
          aria-modal="true"
          aria-labelledby="pair-modal-title"
          onClick={(e) => {
            if (e.target === e.currentTarget) setPairModalOpen(false);
          }}
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/65 backdrop-blur-md p-4"
        >
          <div className="apple-modal-panel animate-apple-modal rounded-3xl w-full max-w-2xl p-6 relative max-h-[90dvh] overflow-y-auto">
            <button
              type="button"
              onClick={() => setPairModalOpen(false)}
              aria-label="Cerrar diálogo"
              className="absolute top-4 right-4 p-1.5 rounded-full bg-white/[0.06] hover:bg-white/[0.12] text-[#a1a1a6] hover:text-white"
            >
              <X className="w-4 h-4" />
            </button>

            <div className="flex items-center gap-2.5 text-[#f5f5f7] font-semibold text-base mb-1">
              <div className="w-8 h-8 rounded-xl bg-[#0a84ff]/15 text-[#0a84ff] flex items-center justify-center">
                <PlusCircle className="w-4 h-4" />
              </div>
              <h3 id="pair-modal-title">Emparejar nuevo nodo al clúster</h3>
            </div>
            <p className="text-xs text-[#86868b] mb-5">
              El orquestador registrará dinámicamente cualquier nodo que envíe su primer latido al puerto gRPC 50050.
            </p>

            <div className="space-y-4 text-xs font-mono">
              <div className="p-4 rounded-2xl bg-black/40 border border-white/[0.08] space-y-2.5">
                <div className="flex items-center justify-between text-[#f5f5f7] font-sans font-medium text-xs">
                  <div className="flex items-center gap-2">
                    <Server className="w-4 h-4 text-[#0a84ff]" />
                    <span>Opción A: Contenedor Docker adicional</span>
                  </div>
                  <button
                    type="button"
                    onClick={() =>
                      copyToClipboard(
                        'docker run -d --name dfs-worker-4 --network host -e DFS_BIND_ADDR=0.0.0.0:50054 -e DFS_ADVERTISED_ADDR=127.0.0.1:50054 -e DFS_ORCHESTRATOR_URL=http://127.0.0.1:50050 dfs-worker:latest',
                        'docker'
                      )
                    }
                    className="flex items-center gap-1 text-[11px] text-[#2997ff] hover:underline font-sans"
                  >
                    {copiedCmd === 'docker' ? <Check className="w-3.5 h-3.5 text-[#30d158]" /> : <Copy className="w-3.5 h-3.5" />}
                    <span>{copiedCmd === 'docker' ? 'Copiado' : 'Copiar'}</span>
                  </button>
                </div>
                <pre className="text-[#d1d1d6] text-[11px] bg-white/[0.04] p-3 rounded-xl border border-white/[0.07] overflow-x-auto whitespace-pre-wrap">
{`docker run -d --name dfs-worker-4 \\
  --network host \\
  -e DFS_BIND_ADDR=0.0.0.0:50054 \\
  -e DFS_ADVERTISED_ADDR=127.0.0.1:50054 \\
  -e DFS_ORCHESTRATOR_URL=http://127.0.0.1:50050 \\
  dfs-worker:latest`}
                </pre>
              </div>

              <div className="p-4 rounded-2xl bg-black/40 border border-white/[0.08] space-y-2.5">
                <div className="flex items-center justify-between text-[#f5f5f7] font-sans font-medium text-xs">
                  <div className="flex items-center gap-2">
                    <Terminal className="w-4 h-4 text-[#30d158]" />
                    <span>Opción B: Servidor físico (Bare-Metal en LAN)</span>
                  </div>
                  <button
                    type="button"
                    onClick={() =>
                      copyToClipboard(
                        'DFS_ADVERTISED_ADDR=192.168.1.150:50051 DFS_ORCHESTRATOR_URL=http://192.168.1.50:50050 DFS_STORAGE_DIR=/mnt/storage ./target/release/worker',
                        'baremetal'
                      )
                    }
                    className="flex items-center gap-1 text-[11px] text-[#2997ff] hover:underline font-sans"
                  >
                    {copiedCmd === 'baremetal' ? <Check className="w-3.5 h-3.5 text-[#30d158]" /> : <Copy className="w-3.5 h-3.5" />}
                    <span>{copiedCmd === 'baremetal' ? 'Copiado' : 'Copiar'}</span>
                  </button>
                </div>
                <pre className="text-[#d1d1d6] text-[11px] bg-white/[0.04] p-3 rounded-xl border border-white/[0.07] overflow-x-auto whitespace-pre-wrap">
{`DFS_ADVERTISED_ADDR=192.168.1.150:50051 \\
DFS_ORCHESTRATOR_URL=http://192.168.1.50:50050 \\
DFS_STORAGE_DIR=/mnt/storage \\
./target/release/worker`}
                </pre>
              </div>

              <div className="p-4 rounded-2xl bg-black/40 border border-white/[0.08] space-y-2">
                <span className="text-[#f5f5f7] font-sans font-medium text-xs block">
                  Volúmenes locales de los nodos actuales
                </span>
                <div className="text-[#d1d1d6] text-[11px] bg-white/[0.04] p-3 rounded-xl border border-white/[0.07] space-y-1">
                  <div>Worker 1: <code className="text-[#2997ff]">./data/worker-1/chunks/</code></div>
                  <div>Worker 2: <code className="text-[#2997ff]">./data/worker-2/chunks/</code></div>
                  <div>Worker 3: <code className="text-[#2997ff]">./data/worker-3/chunks/</code></div>
                </div>
              </div>
            </div>

            <div className="flex justify-end pt-5">
              <button
                type="button"
                onClick={() => setPairModalOpen(false)}
                className="px-5 py-2 rounded-full bg-white/[0.08] hover:bg-white/[0.14] text-[#f5f5f7] text-xs font-medium font-sans"
              >
                Entendido
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}

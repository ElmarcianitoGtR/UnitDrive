import type { APIRoute } from 'astro';
import { ORCHESTRATOR_BASE_URL } from '../../../lib/constants';

export const GET: APIRoute = async () => {
  try {
    const res = await fetch(`${ORCHESTRATOR_BASE_URL}/api/v1/cluster/status`, {
      headers: {
        Accept: 'application/json',
      },
    });

    if (!res.ok) {
      return new Response(
        JSON.stringify({
          error: `Orchestrator returned HTTP ${res.status}`,
          cluster_health: 'CRITICAL',
          capacity: { total_capacity_bytes: 0, available_capacity_bytes: 0, used_capacity_bytes: 0, used_pct: 0 },
          catalog: { total_files: 0, total_versions: 0, committed_chunk_replicas: 0, pending_purges: 0 },
          nodes: [],
        }),
        {
          status: res.status,
          headers: { 'Content-Type': 'application/json' },
        }
      );
    }

    const data = await res.json();
    return new Response(JSON.stringify(data), {
      status: 200,
      headers: {
        'Content-Type': 'application/json',
        'Cache-Control': 'no-store, max-age=0',
      },
    });
  } catch (err: any) {
    return new Response(
      JSON.stringify({
        error: `Failed to connect to DFS Orchestrator: ${err.message}`,
        cluster_health: 'CRITICAL',
        capacity: { total_capacity_bytes: 0, available_capacity_bytes: 0, used_capacity_bytes: 0, used_pct: 0 },
        catalog: { total_files: 0, total_versions: 0, committed_chunk_replicas: 0, pending_purges: 0 },
        nodes: [],
      }),
      {
        status: 502,
        headers: { 'Content-Type': 'application/json' },
      }
    );
  }
};

import type { APIRoute } from 'astro';
import { ORCHESTRATOR_BASE_URL } from '../../../../../lib/constants';

// POST /api/cluster/nodes/[node_id]/sync -> Sincronizar y auditar disco físico del nodo
export const POST: APIRoute = async ({ params }) => {
  const nodeId = params.node_id;
  if (!nodeId) {
    return new Response(JSON.stringify({ error: 'Missing node_id parameter' }), {
      status: 400,
      headers: { 'Content-Type': 'application/json' },
    });
  }

  try {
    const res = await fetch(`${ORCHESTRATOR_BASE_URL}/api/v1/cluster/nodes/${encodeURIComponent(nodeId)}/sync`, {
      method: 'POST',
    });

    const data = await res.json();
    return new Response(JSON.stringify(data), {
      status: res.status,
      headers: { 'Content-Type': 'application/json' },
    });
  } catch (err: any) {
    return new Response(
      JSON.stringify({ error: `Sync node error: ${err.message}` }),
      { status: 502, headers: { 'Content-Type': 'application/json' } }
    );
  }
};

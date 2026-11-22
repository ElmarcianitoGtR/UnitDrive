import type { APIRoute } from 'astro';
import { ORCHESTRATOR_BASE_URL } from '../../../../lib/constants';

// PATCH /api/files/[file_id] -> Renombrar / Actualizar ruta virtual de un archivo
export const PATCH: APIRoute = async ({ params, request }) => {
  const fileId = params.file_id;
  if (!fileId) {
    return new Response(JSON.stringify({ error: 'Missing file_id parameter' }), {
      status: 400,
      headers: { 'Content-Type': 'application/json' },
    });
  }

  try {
    const body = await request.json();
    const res = await fetch(`${ORCHESTRATOR_BASE_URL}/api/v1/files/${encodeURIComponent(fileId)}`, {
      method: 'PATCH',
      headers: {
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(body),
    });

    const data = await res.json();
    return new Response(JSON.stringify(data), {
      status: res.status,
      headers: { 'Content-Type': 'application/json' },
    });
  } catch (err: any) {
    return new Response(
      JSON.stringify({ error: `Update proxy error: ${err.message}` }),
      { status: 502, headers: { 'Content-Type': 'application/json' } }
    );
  }
};

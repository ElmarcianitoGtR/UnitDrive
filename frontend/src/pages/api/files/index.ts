import type { APIRoute } from 'astro';
import { ORCHESTRATOR_BASE_URL } from '../../../lib/constants';

// GET /api/files -> Proxy a GET /api/v1/files en Orchestrator
export const GET: APIRoute = async () => {
  try {
    const res = await fetch(`${ORCHESTRATOR_BASE_URL}/api/v1/files`, {
      headers: { Accept: 'application/json' },
    });

    if (!res.ok) {
      return new Response(JSON.stringify({ error: `Orchestrator error: ${res.status}` }), {
        status: res.status,
        headers: { 'Content-Type': 'application/json' },
      });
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
      JSON.stringify({ error: `Connection failed: ${err.message}` }),
      { status: 502, headers: { 'Content-Type': 'application/json' } }
    );
  }
};

// POST /api/files -> Proxy a POST /api/v1/files/upload en Orchestrator (multipart/form-data)
export const POST: APIRoute = async ({ request }) => {
  try {
    const contentType = request.headers.get('content-type') || '';
    if (!contentType.includes('multipart/form-data')) {
      return new Response(JSON.stringify({ error: 'Content-Type must be multipart/form-data' }), {
        status: 400,
        headers: { 'Content-Type': 'application/json' },
      });
    }

    const body = await request.arrayBuffer();

    const res = await fetch(`${ORCHESTRATOR_BASE_URL}/api/v1/files/upload`, {
      method: 'POST',
      headers: {
        'Content-Type': contentType,
      },
      body: body,
    });

    const data = await res.json();
    return new Response(JSON.stringify(data), {
      status: res.status,
      headers: { 'Content-Type': 'application/json' },
    });
  } catch (err: any) {
    return new Response(
      JSON.stringify({ error: `Upload proxy error: ${err.message}` }),
      { status: 502, headers: { 'Content-Type': 'application/json' } }
    );
  }
};

// DELETE /api/files -> Proxy a DELETE /api/v1/files en Orchestrator (?path=... | ?file_id=... &version=...)
export const DELETE: APIRoute = async ({ url }) => {
  try {
    const orchestratorUrl = new URL(`${ORCHESTRATOR_BASE_URL}/api/v1/files`);
    url.searchParams.forEach((val, key) => {
      orchestratorUrl.searchParams.set(key, val);
    });

    const res = await fetch(orchestratorUrl.toString(), {
      method: 'DELETE',
    });

    const data = await res.json();
    return new Response(JSON.stringify(data), {
      status: res.status,
      headers: { 'Content-Type': 'application/json' },
    });
  } catch (err: any) {
    return new Response(
      JSON.stringify({ error: `Delete proxy error: ${err.message}` }),
      { status: 502, headers: { 'Content-Type': 'application/json' } }
    );
  }
};

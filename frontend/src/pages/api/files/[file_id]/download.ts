import type { APIRoute } from 'astro';
import { ORCHESTRATOR_BASE_URL } from '../../../../lib/constants';

// GET /api/files/[file_id]/download?version=... -> Streaming proxy hacia el Orchestrator
export const GET: APIRoute = async ({ params, url }) => {
  const fileId = params.file_id;
  if (!fileId) {
    return new Response(JSON.stringify({ error: 'Missing file_id parameter' }), {
      status: 400,
      headers: { 'Content-Type': 'application/json' },
    });
  }

  try {
    const version = url.searchParams.get('version');
    let targetUrl = `${ORCHESTRATOR_BASE_URL}/api/v1/files/${encodeURIComponent(fileId)}/download`;
    if (version) {
      targetUrl += `?version=${encodeURIComponent(version)}`;
    }

    const orchestratorRes = await fetch(targetUrl);
    if (!orchestratorRes.ok) {
      const errText = await orchestratorRes.text();
      return new Response(errText, {
        status: orchestratorRes.status,
        headers: {
          'Content-Type': orchestratorRes.headers.get('content-type') || 'application/json',
        },
      });
    }

    const responseHeaders = new Headers();
    const headersToForward = [
      'content-type',
      'content-disposition',
      'content-length',
      'x-dfs-checksum-sha256',
      'x-dfs-version',
    ];

    headersToForward.forEach((h) => {
      const val = orchestratorRes.headers.get(h);
      if (val) responseHeaders.set(h, val);
    });

    return new Response(orchestratorRes.body, {
      status: 200,
      headers: responseHeaders,
    });
  } catch (err: any) {
    return new Response(
      JSON.stringify({ error: `Streaming download proxy error: ${err.message}` }),
      { status: 502, headers: { 'Content-Type': 'application/json' } }
    );
  }
};

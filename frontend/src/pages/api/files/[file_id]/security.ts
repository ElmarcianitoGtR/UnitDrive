import type { APIRoute } from 'astro';
import { ORCHESTRATOR_BASE_URL } from '../../../../lib/constants';

// GET /api/files/[file_id]/security -> Consulta de auditoría y base de datos pública CIRCL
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
    let targetUrl = `${ORCHESTRATOR_BASE_URL}/api/v1/files/${encodeURIComponent(fileId)}/security`;
    if (version) {
      targetUrl += `?version=${encodeURIComponent(version)}`;
    }

    const res = await fetch(targetUrl);
    if (!res.ok) {
      const err = await res.json();
      return new Response(JSON.stringify(err), {
        status: res.status,
        headers: { 'Content-Type': 'application/json' },
      });
    }

    const orchestratorData = await res.json();
    const sha256 = orchestratorData.sha256_digest;

    // Consumir el servicio de API REST pública de CIRCL Hash Lookup
    let circlResult: any = null;
    let isLiveChecked = false;

    try {
      const controller = new AbortController();
      const timeoutId = setTimeout(() => controller.abort(), 2500);

      const circlRes = await fetch(`https://hashlookup.circl.lu/lookup/sha256/${sha256}`, {
        headers: { Accept: 'application/json' },
        signal: controller.signal,
      });
      clearTimeout(timeoutId);

      if (circlRes.status === 200) {
        circlResult = await circlRes.json();
        isLiveChecked = true;
      } else if (circlRes.status === 404) {
        isLiveChecked = true;
        circlResult = {
          status: 404,
          message: 'No reportado en bases de amenazas públicas (Archivo no malicioso conocido).',
        };
      }
    } catch {
      // Si la API pública no responde o no hay acceso a internet exterior
      isLiveChecked = false;
    }

    const responsePayload = {
      ...orchestratorData,
      public_api_live_check: isLiveChecked,
      circl_details: circlResult,
    };

    return new Response(JSON.stringify(responsePayload), {
      status: 200,
      headers: {
        'Content-Type': 'application/json',
        'Cache-Control': 'no-store, max-age=0',
      },
    });
  } catch (err: any) {
    return new Response(
      JSON.stringify({ error: `Security check error: ${err.message}` }),
      { status: 502, headers: { 'Content-Type': 'application/json' } }
    );
  }
};

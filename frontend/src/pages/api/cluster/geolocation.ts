import type { APIRoute } from 'astro';

// GET /api/cluster/geolocation -> Consume el servicio de API REST pública ip-api.com
export const GET: APIRoute = async () => {
  try {
    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), 2000);

    const res = await fetch('http://ip-api.com/json/?fields=status,message,country,countryCode,regionName,city,isp,query', {
      signal: controller.signal,
    });
    clearTimeout(timeoutId);

    if (res.ok) {
      const data = await res.json();
      return new Response(JSON.stringify(data), {
        status: 200,
        headers: { 'Content-Type': 'application/json', 'Cache-Control': 'public, max-age=60' },
      });
    }

    return new Response(
      JSON.stringify({
        status: 'fail',
        message: 'No geolocation available',
      }),
      { status: 200, headers: { 'Content-Type': 'application/json' } }
    );
  } catch {
    return new Response(
      JSON.stringify({
        status: 'offline',
        country: 'Red Local / Distribuida',
        city: 'Clúster Privado',
        isp: 'LAN / WAN DFS-Rust',
        query: '127.0.0.1',
      }),
      { status: 200, headers: { 'Content-Type': 'application/json' } }
    );
  }
};

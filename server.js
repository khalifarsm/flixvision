const http = require('http');
const https = require('https');
const url = require('url');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');

const PORT = 3000;
const TMDB_API = '2f3cb5763db1117fcba3948632f8aad9';
const USER_AGENT = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36';

// ─── In-memory cache ───
// Map<id, { masterUrl, referer, host, expiresAt, extractedAt }>
const streamCache = new Map();

// ─── Movie catalog cache ───
let movieCatalog = null;
let movieCatalogBuilding = false;
let movieCatalogAt = 0;

// ─── HTTP helpers ───

function httpGet(targetUrl, headers = {}, maxRedirects = 5) {
  return new Promise((resolve, reject) => {
    const parsed = new URL(targetUrl);
    const mod = parsed.protocol === 'http:' ? http : https;
    const defaultPort = parsed.protocol === 'http:' ? 80 : 443;
    const opts = {
      hostname: parsed.hostname,
      port: parsed.port || defaultPort,
      path: parsed.pathname + parsed.search,
      method: 'GET',
      agent: false,
      headers: { 'User-Agent': USER_AGENT, ...headers },
    };
    const req = mod.request(opts, (res) => {
      if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location && maxRedirects > 0) {
        let loc = res.headers.location;
        if (loc.startsWith('/')) loc = `${parsed.protocol}//${parsed.host}${loc}`;
        return resolve(httpGet(loc, headers, maxRedirects - 1));
      }
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => resolve({
        status: res.statusCode,
        headers: res.headers,
        body: Buffer.concat(chunks),
        bodyText: Buffer.concat(chunks).toString('utf8'),
      }));
    });
    req.on('error', reject);
    req.setTimeout(30000, () => { req.destroy(); reject(new Error('timeout')); });
    req.end();
  });
}

function httpGetStream(targetUrl, headers = {}) {
  return new Promise((resolve, reject) => {
    const parsed = new URL(targetUrl);
    const mod = parsed.protocol === 'http:' ? http : https;
    const defaultPort = parsed.protocol === 'http:' ? 80 : 443;
    const opts = {
      hostname: parsed.hostname,
      port: parsed.port || defaultPort,
      path: parsed.pathname + parsed.search,
      method: 'GET',
      agent: false,
      headers: { 'User-Agent': USER_AGENT, ...headers },
    };
    const req = mod.request(opts, (res) => {
      resolve({ status: res.statusCode, headers: res.headers, stream: res });
    });
    req.on('error', reject);
    req.setTimeout(60000, () => { req.destroy(); reject(new Error('timeout')); });
    req.end();
  });
}

// ─── Stream extraction (Cloudnestra chain) ───

function match(str, regex) {
  const m = str.match(regex);
  return m ? m[1] : null;
}

async function extractStream(imdbId, type, season, episode) {
  const embedType = type === 'tv' ? 'tv' : 'movie';
  let embedPath = `/embed/${embedType}/${imdbId}`;
  if (type === 'tv' && season && episode) embedPath += `/${season}-${episode}`;
  const embedUrl = `https://vsembed.ru${embedPath}`;

  // Small delay to avoid rate limiting
  await new Promise(r => setTimeout(r, 2000));

  const r1 = await httpGet(embedUrl, { 'Referer': 'https://vsembed.ru' });
  if (r1.status === 429) {
    await new Promise(r => setTimeout(r, 5000));
    const retry = await httpGet(embedUrl, { 'Referer': 'https://vsembed.ru' });
    if (retry.status !== 200) throw new Error(`embed rate limited (429) after retry`);
    r1.bodyText = retry.bodyText;
  } else if (r1.status !== 200) {
    throw new Error(`vsembed.ru returned ${r1.status} for ${imdbId}`);
  }

  const iframeMatch = r1.bodyText.match(/src="\/\/([^"]+\/rcp\/[^"]+)"/);
  if (!iframeMatch) throw new Error(`no rcp iframe found in vsembed response for ${imdbId}`);
  const rcpUrl = `https://${iframeMatch[1]}`;

  const r2 = await httpGet(rcpUrl, { 'Referer': 'https://vsembed.ru/' });
  if (r2.status !== 200) throw new Error(`cloudnestra rcp returned ${r2.status}`);
  const prorcpMatch = r2.bodyText.match(/src:\s*'\/prorcp\/([^']+)'/);
  if (!prorcpMatch) throw new Error('no prorcp path in cloudnestra response');

  const rcpParsed = new URL(rcpUrl);
  const baseDom = `${rcpParsed.protocol}//${rcpParsed.hostname}`;
  const prorcpUrl = `${baseDom}/prorcp/${prorcpMatch[1]}`;

  const r3 = await httpGet(prorcpUrl, { 'Referer': baseDom + '/' });
  if (r3.status !== 200) throw new Error(`prorcp returned ${r3.status}`);
  const masterUrlsMatch = r3.bodyText.match(/var master_urls\s*=\s*"([^"]+)"/);
  if (!masterUrlsMatch) throw new Error('no master_urls in prorcp response');
  const masterUrlsRaw = masterUrlsMatch[1];

  const hostMatch = masterUrlsRaw.match(/https?:\/\/([^/]+)\//);
  if (!hostMatch) throw new Error('no stream host in master_urls');
  const streamHost = hostMatch[1];

  const tokenUrl = `https://${streamHost}/generate.php`;
  const r4 = await httpGet(tokenUrl, { 'Referer': prorcpUrl });
  if (r4.status !== 200) throw new Error(`token endpoint returned ${r4.status}`);
  const token = r4.bodyText.trim();
  if (!token || token.length < 10) throw new Error(`invalid token from ${streamHost}`);

  const urls = masterUrlsRaw.split(/\s+or\s+/);
  const masterUrl = urls[0].replace(/__TOKEN__/g, token).replace(/__TOKENPG__/g, token);

  const r5 = await httpGet(masterUrl, { 'Referer': baseDom + '/' });
  if (r5.status !== 200) throw new Error(`master playlist returned ${r5.status}`);
  if (!r5.bodyText.includes('#EXTM3U')) throw new Error('master response is not a valid m3u8 playlist');

  return {
    masterUrl,
    referer: baseDom + '/',
    streamHost,
    extractedAt: Date.now(),
    expiresAt: Date.now() + 3.5 * 60 * 60 * 1000,
  };
}

// Cache extraction failures so we don't hammer upstream for known-broken movies
const failureCache = new Map();

async function getOrExtractStream(imdbId, type, season, episode) {
  const cacheKey = `${imdbId}_${type || 'movie'}_${season || ''}_${episode || ''}`;

  // Check failure cache first
  const failed = failureCache.get(cacheKey);
  if (failed && Date.now() < failed.retryAt) {
    throw new Error(failed.reason);
  }
  failureCache.delete(cacheKey);

  const cached = streamCache.get(cacheKey);
  if (cached && Date.now() < cached.expiresAt) {
    return { ...cached, cacheKey, fromCache: true };
  }

  console.log(`[EXTRACT] ${cacheKey}`);
  try {
    const result = await extractStream(imdbId, type, season, episode);
    streamCache.set(cacheKey, { ...result, cacheKey });
    return { ...result, cacheKey, fromCache: false };
  } catch (e) {
    // Cache failure for 5 minutes
    failureCache.set(cacheKey, { reason: e.message, retryAt: Date.now() + 5 * 60 * 1000 });
    throw e;
  }
}

// ─── M3U8 proxy: rewrite URLs to route through backend ───

function rewriteM3U8(content, streamId, baseUrl) {
  const lines = content.split('\n');
  const rewritten = lines.map(line => {
    const trimmed = line.trim();
    // Skip tags and empty lines
    if (!trimmed || trimmed.startsWith('#')) return line;

    // Resolve relative URL against base
    let absUrl;
    if (trimmed.startsWith('http://') || trimmed.startsWith('https://')) {
      absUrl = trimmed;
    } else if (trimmed.startsWith('//')) {
      absUrl = 'https:' + trimmed;
    } else {
      try {
        absUrl = new URL(trimmed, baseUrl).href;
      } catch {
        return line;
      }
    }

    // Encode the target URL for proxying
    const proxyUrl = `/api/stream/${streamId}/proxy?url=${encodeURIComponent(absUrl)}`;
    return proxyUrl;
  });
  return rewritten.join('\n');
}

// ─── Request router ───

async function handleRequest(req, res) {
  const parsed = url.parse(req.url, true);
  const pathname = parsed.pathname;
  console.log(`[REQ] ${req.method} ${pathname}`);

  // CORS
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }

  // ─── Static files ───
  if (pathname === '/' || pathname === '/index.html') {
    const indexPath = path.join(__dirname, 'index.html');
    if (fs.existsSync(indexPath)) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      fs.createReadStream(indexPath).pipe(res);
    } else {
      res.writeHead(404); res.end('Not found');
    }
    return;
  }

  // ─── TMDB Search ───
  if (pathname === '/api/search') {
    try {
      const q = parsed.query.q;
      if (!q) { res.writeHead(400); res.end(JSON.stringify({ error: 'Missing q' })); return; }
      const r = await httpGet(`https://api.themoviedb.org/3/search/multi?api_key=${TMDB_API}&query=${encodeURIComponent(q)}&page=1`);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(r.body);
    } catch (e) {
      res.writeHead(500); res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // ─── TMDB Details ───
  if (pathname === '/api/details') {
    try {
      const { id, type } = parsed.query;
      if (!id) { res.writeHead(400); res.end(JSON.stringify({ error: 'Missing id' })); return; }
      const mediaType = type === 'tv' ? 'tv' : 'movie';
      const r = await httpGet(`https://api.themoviedb.org/3/${mediaType}/${id}?api_key=${TMDB_API}&append_to_response=credits,videos,similar,recommendations`);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(r.body);
    } catch (e) {
      res.writeHead(500); res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // ─── TMDB Season/Episodes ───
  if (pathname === '/api/season') {
    try {
      const { showId, season } = parsed.query;
      const r = await httpGet(`https://api.themoviedb.org/3/tv/${showId}/season/${season}?api_key=${TMDB_API}`);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(r.body);
    } catch (e) {
      res.writeHead(500); res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // ─── TMDB Genre list ───
  if (pathname === '/api/genres') {
    try {
      const { type } = parsed.query;
      const r = await httpGet(`https://api.themoviedb.org/3/genre/${type || 'movie'}/list?api_key=${TMDB_API}`);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(r.body);
    } catch (e) {
      res.writeHead(500); res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // ─── TMDB Discover/Popular ───
  if (pathname === '/api/list') {
    try {
      const { type, genre, page } = parsed.query;
      let apiUrl;
      if (genre) {
        apiUrl = `https://api.themoviedb.org/3/discover/${type || 'movie'}?api_key=${TMDB_API}&with_genres=${genre}&sort_by=popularity.desc&page=${page || 1}`;
      } else {
        apiUrl = `https://api.themoviedb.org/3/${type || 'movie'}/popular?api_key=${TMDB_API}&page=${page || 1}`;
      }
      const r = await httpGet(apiUrl);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(r.body);
    } catch (e) {
      res.writeHead(500); res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // ─── TMDB Trending/Top ───
  if (pathname === '/api/trending') {
    try {
      const page = parsed.query.page || 1;
      const r = await httpGet(`https://api.themoviedb.org/3/trending/all/week?api_key=${TMDB_API}&page=${page}`);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(r.body);
    } catch (e) {
      res.writeHead(500); res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  if (pathname === '/api/top_rated') {
    try {
      const page = parsed.query.page || 1;
      const r = await httpGet(`https://api.themoviedb.org/3/movie/top_rated?api_key=${TMDB_API}&page=${page}`);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(r.body);
    } catch (e) {
      res.writeHead(500); res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // ─── Extract stream URL ───
  if (pathname === '/api/extract') {
    try {
      const { imdb, type, season, episode } = parsed.query;
      if (!imdb) { res.writeHead(400); res.end(JSON.stringify({ error: 'Missing imdb' })); return; }
      const result = await getOrExtractStream(imdb, type || 'movie', season, episode);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        streamUrl: `/api/stream/${result.cacheKey}/master.m3u8`,
        expiresAt: result.expiresAt,
        fromCache: result.fromCache,
      }));
    } catch (e) {
      res.writeHead(500); res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // ─── Stream proxy: master.m3u8 ───
  const masterMatch = pathname.match(/^\/api\/stream\/(.+)\/master\.m3u8$/);
  if (masterMatch) {
    const streamId = masterMatch[1];
    let cached = streamCache.get(streamId);

    // Auto-extract if not cached (streamId format: {imdb}_movie__)
    if (!cached) {
      const parts = streamId.split('_');
      const imdb = parts[0];
      if (imdb && imdb.startsWith('tt')) {
        try {
          const type = parts[1] || 'movie';
          const season = parts[2] || undefined;
          const episode = parts[3] || undefined;
          await getOrExtractStream(imdb, type, season || undefined, episode || undefined);
          cached = streamCache.get(streamId);
        } catch (e) {
          res.writeHead(502); res.end(JSON.stringify({ error: `Extraction failed: ${e.message}` }));
          return;
        }
      }
    }

    if (!cached) {
      res.writeHead(404); res.end(JSON.stringify({ error: 'Stream not found or expired' }));
      return;
    }

    try {
      const r = await httpGet(cached.masterUrl, { 'Referer': cached.referer });
      if (r.status !== 200) { res.writeHead(502); res.end('upstream error'); return; }

      // Rewrite inner URLs to go through proxy
      const body = r.bodyText;
      const lines = body.split('\n');
      const rewritten = lines.map(line => {
        const trimmed = line.trim();
        if (!trimmed || trimmed.startsWith('#')) return line;

        let absUrl;
        if (trimmed.startsWith('http')) {
          absUrl = trimmed;
        } else if (trimmed.startsWith('//')) {
          absUrl = 'https:' + trimmed;
        } else {
          absUrl = new URL(trimmed, cached.masterUrl).href;
        }

        return `/api/stream/${streamId}/proxy?url=${encodeURIComponent(absUrl)}`;
      });

      res.writeHead(200, {
        'Content-Type': 'application/vnd.apple.mpegurl',
        'Access-Control-Allow-Origin': '*',
        'Cache-Control': 'no-cache',
      });
      res.end(rewritten.join('\n'));
    } catch (e) {
      res.writeHead(500); res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // ─── Stream proxy: generic URL proxy ───
  if (pathname === `/api/stream/${decodeURIComponent(pathname.split('/')[3] || '')}/proxy` || pathname.includes('/proxy')) {
    // Extract streamId from path
    const parts = pathname.split('/');
    const proxyMatch = pathname.match(/^\/api\/stream\/(.+)\/proxy$/);
    if (!proxyMatch) {
      res.writeHead(404); res.end('Not found');
      return;
    }

    const streamId = proxyMatch[1];
    const targetUrl = parsed.query.url;
    if (!targetUrl) { res.writeHead(400); res.end('Missing url'); return; }

    const cached = streamCache.get(streamId);
    const referer = cached ? cached.referer : 'https://cloudorchestranova.com/';

    try {
      const r = await httpGetStream(targetUrl, { 'Referer': referer });

      const contentType = r.headers['content-type'] || 'application/octet-stream';
      const passHeaders = {
        'Content-Type': contentType,
        'Access-Control-Allow-Origin': '*',
        'Cache-Control': 'public, max-age=86400',
      };

      // For m3u8 content, rewrite inner URLs
      const isM3U8 = contentType.includes('mpegurl') || contentType.includes('m3u8') || targetUrl.endsWith('.m3u8') || targetUrl.endsWith('.m3u');
      if (isM3U8) {
        passHeaders['Content-Type'] = 'application/vnd.apple.mpegurl';
        const chunks = [];
        r.stream.on('data', c => chunks.push(c));
        r.stream.on('end', () => {
          const body = Buffer.concat(chunks).toString('utf8');
          const lines = body.split('\n');
          const rewritten = lines.map(line => {
            const trimmed = line.trim();
            if (!trimmed || trimmed.startsWith('#')) return line;

            let absUrl;
            if (trimmed.startsWith('http')) {
              absUrl = trimmed;
            } else if (trimmed.startsWith('//')) {
              absUrl = 'https:' + trimmed;
            } else {
              absUrl = new URL(trimmed, targetUrl).href;
            }

            return `/api/stream/${streamId}/proxy?url=${encodeURIComponent(absUrl)}`;
          });

          res.writeHead(200, passHeaders);
          res.end(rewritten.join('\n'));
        });
      } else {
        // Stream binary content directly (video segments)
        // Override content-type: stream hosts often serve video as text/html
        passHeaders['Content-Type'] = 'video/mp2t';
        if (r.headers['content-length']) passHeaders['Content-Length'] = r.headers['content-length'];
        if (r.headers['transfer-encoding']) passHeaders['Transfer-Encoding'] = r.headers['transfer-encoding'];
        res.writeHead(r.status, passHeaders);
        r.stream.pipe(res);
      }
    } catch (e) {
      res.writeHead(502); res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // ─── Validate stream for direct playback ───
  if (pathname === '/api/movies/validate') {
    try {
      const { imdb } = parsed.query;
      if (!imdb) { res.writeHead(400); res.end(JSON.stringify({ error: 'Missing imdb' })); return; }
      const result = await getOrExtractStream(imdb, 'movie');
      res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
      res.end(JSON.stringify({
        ok: true,
        streamUrl: `/api/stream/${result.cacheKey}/master.m3u8`,
        expiresAt: result.expiresAt,
      }));
    } catch (e) {
      res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
      res.end(JSON.stringify({ ok: false, error: e.message }));
    }
    return;
  }

  // ─── On-demand stream via TMDB ID ───
  if (pathname === '/api/movies/play') {
    try {
      const tmdbId = parsed.query.id;
      if (!tmdbId) { res.writeHead(400); res.end(JSON.stringify({ error: 'Missing id' })); return; }
      const details = await httpGet(`https://api.themoviedb.org/3/movie/${tmdbId}?api_key=${TMDB_API}&append_to_response=external_ids`);
      const data = JSON.parse(details.bodyText);
      const imdb = data.external_ids?.imdb_id;
      if (!imdb) { res.writeHead(404); res.end(JSON.stringify({ error: 'No IMDB ID found' })); return; }
      const result = await getOrExtractStream(imdb, 'movie');
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        streamUrl: `/api/stream/${result.cacheKey}/master.m3u8`,
        expiresAt: result.expiresAt,
      }));
    } catch (e) {
      res.writeHead(500); res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // ─── On-demand stream via IMDB ID (for catalog directSource) ───
  if (pathname === '/api/movies/stream') {
    try {
      const { imdb, type, season, episode } = parsed.query;
      if (!imdb) { res.writeHead(400); res.end(JSON.stringify({ error: 'Missing imdb' })); return; }
      const mediaType = type || 'movie';
      const result = await getOrExtractStream(imdb, mediaType, season || undefined, episode || undefined);
      res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
      res.end(JSON.stringify({
        streamUrl: `/api/stream/${result.cacheKey}/master.m3u8`,
        expiresAt: result.expiresAt,
      }));
    } catch (e) {
      res.writeHead(500, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // ─── Movie catalog (IPTV format) ───
  if (pathname === '/api/movies') {
    if (movieCatalog) {
      const host = req.headers.host || `localhost:${PORT}`;
      const proto = (req.headers['x-forwarded-proto'] || 'http');
      const origin = `${proto}://${host}`;
      const catalog = movieCatalog.map(m => ({
        ...m,
        directSource: m.directSource ? origin + m.directSource : '',
      }));
      res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
      res.end(JSON.stringify(catalog));
      return;
    }
    if (movieCatalogBuilding) {
      res.writeHead(202, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ status: 'building', message: 'Catalog is being built, try again in a moment' }));
      return;
    }
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: 'empty', message: 'No catalog yet' }));
    return;
  }

  // ─── Build catalog trigger ───
  if (pathname === '/api/build-catalog') {
    buildMovieCatalog();
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: 'building' }));
    return;
  }

  // ─── Status ───
  if (pathname === '/api/status') {
    const entries = [];
    for (const [key, val] of streamCache.entries()) {
      entries.push({
        key,
        expiresAt: new Date(val.expiresAt).toISOString(),
        expired: Date.now() > val.expiresAt,
        masterUrl: val.masterUrl.substring(0, 80) + '...',
      });
    }
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ cached: entries.length, entries }));
    return;
  }

  res.writeHead(404); res.end('Not found');
}

// ─── Movie catalog builder ───

function formatDuration(seconds) {
  if (!seconds) return '00:00:00';
  const h = Math.floor(seconds / 3600);
  const m = Math.floor((seconds % 3600) / 60);
  const s = seconds % 60;
  return `${String(h).padStart(2,'0')}:${String(m).padStart(2,'0')}:${String(s).padStart(2,'0')}`;
}

async function buildMovieCatalog() {
  if (movieCatalogBuilding) return;
  movieCatalogBuilding = true;
  console.log('[CATALOG] Building movie catalog...');
  const startTime = Date.now();

  try {
    const PAGES_TO_FETCH = 50;
    const allMovies = [];

    // Fetch pages in batches of 5
    for (let batch = 0; batch < PAGES_TO_FETCH; batch += 5) {
      const pagePromises = [];
      for (let p = batch + 1; p <= Math.min(batch + 5, PAGES_TO_FETCH); p++) {
        pagePromises.push(
          httpGet(`https://api.themoviedb.org/3/discover/movie?api_key=${TMDB_API}&sort_by=popularity.desc&page=${p}&with_original_language=en`)
            .then(r => JSON.parse(r.bodyText))
            .catch(() => ({ results: [] }))
        );
      }
      const pages = await Promise.all(pagePromises);
      for (const page of pages) {
        allMovies.push(...(page.results || []));
      }
      console.log(`[CATALOG] Fetched pages ${batch+1}-${Math.min(batch+5, PAGES_TO_FETCH)}, total: ${allMovies.length}`);
    }

    console.log(`[CATALOG] Fetched ${allMovies.length} movies from TMDB. Fetching details...`);

    // Fetch details in batches of 10 to get IMDB IDs, cast, director
    const catalog = [];
    for (let i = 0; i < allMovies.length; i += 10) {
      const batch = allMovies.slice(i, i + 10);
      const detailPromises = batch.map(m =>
        httpGet(`https://api.themoviedb.org/3/movie/${m.id}?api_key=${TMDB_API}&append_to_response=credits,external_ids`)
          .then(r => {
            const d = JSON.parse(r.bodyText);
            const credits = d.credits || {};
            const cast = (credits.cast || []).slice(0, 10).map(c => c.name).join(', ');
            const directors = (credits.crew || []).filter(c => c.job === 'Director').map(c => c.name).join(', ');
            const genres = (d.genres || []).map(g => g.name).join(', ');
            const year = (d.release_date || '').substring(0, 4);
            const title = d.title || m.title || 'Untitled';
            const imdb = d.external_ids?.imdb_id || '';

            return {
              num: m.id,
              streamId: m.id,
              name: year ? `${title} (${year})` : title,
              streamType: null,
              streamIcon: null,
              rating: String(d.vote_average || 0),
              rating5based: null,
              added: null,
              categoryId: null,
              customSid: null,
              containerExtension: 'mkv',
              directSource: imdb
                ? `/api/stream/${imdb}_movie__/master.m3u8`
                : '',
              plot: d.overview || '',
              cast,
              director: directors,
              genre: genres,
              releaseDate: d.release_date || '',
              duration: formatDuration(d.runtime),
              movieImage: m.poster_path
                ? `https://image.tmdb.org/t/p/w600_and_h900_bestv2${m.poster_path}`
                : '',
              backdropPath: m.backdrop_path
                ? `https://image.tmdb.org/t/p/w1280${m.backdrop_path}`
                : '',
            };
          })
          .catch(e => {
            console.error(`[CATALOG] Detail fail ${m.id}: ${e.message}`);
            return null;
          })
      );
      const results = await Promise.all(detailPromises);
      catalog.push(...results.filter(Boolean));
      if ((i + 10) % 100 === 0 || i + 10 >= allMovies.length) {
        console.log(`[CATALOG] Details: ${catalog.length}/${allMovies.length}`);
      }
    }

    movieCatalog = catalog;
    movieCatalogAt = Date.now();
    console.log(`[CATALOG] Done! ${catalog.length} movies in ${((Date.now() - startTime) / 1000).toFixed(1)}s`);
  } catch (e) {
    console.error(`[CATALOG] Build failed: ${e.message}`);
  } finally {
    movieCatalogBuilding = false;
  }
}

// ─── Token refresh scheduler ───

function startRefreshScheduler() {
  setInterval(() => {
    const now = Date.now();
    for (const [key, val] of streamCache.entries()) {
      // Refresh 30 min before expiry
      if (now > val.expiresAt - 30 * 60 * 1000 && now < val.expiresAt) {
        console.log(`[REFRESH] ${key}`);
        const parts = key.split('_');
        const imdb = parts[0];
        const type = parts[1] || 'movie';
        const season = parts[2] || undefined;
        const episode = parts[3] || undefined;
        extractStream(imdb, type, season || undefined, episode || undefined)
          .then(result => {
            streamCache.set(key, { ...result, cacheKey: key });
            console.log(`[REFRESH OK] ${key}`);
          })
          .catch(e => console.error(`[REFRESH FAIL] ${key}: ${e.message}`));
      }
      // Remove expired entries
      if (now > val.expiresAt) {
        console.log(`[EXPIRED] ${key}`);
        streamCache.delete(key);
      }
    }
  }, 5 * 60 * 1000); // Check every 5 minutes
}

// ─── Start ───

process.on('uncaughtException', (err) => console.error('Uncaught:', err.message));
process.on('unhandledRejection', (err) => console.error('Unhandled:', err?.message || err));

const server = http.createServer(async (req, res) => {
  try {
    await handleRequest(req, res);
  } catch (err) {
    console.error('Request error:', err.message);
    if (!res.headersSent) {
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: err.message }));
    }
  }
});

server.listen(PORT, () => {
  console.log(`\n  FlixVision Proxy Server`);
  console.log(`  http://localhost:${PORT}\n`);
  console.log(`  Endpoints:`);
  console.log(`    GET /                          - Web app`);
  console.log(`    GET /api/search?q=             - Search TMDB`);
  console.log(`    GET /api/details?id=&type=     - Movie/TV details`);
  console.log(`    GET /api/trending              - Trending`);
  console.log(`    GET /api/list?type=&genre=     - Popular/Discover`);
  console.log(`    GET /api/extract?imdb=&type=   - Extract stream URL`);
  console.log(`    GET /api/stream/:id/master.m3u8 - Proxied master playlist`);
  console.log(`    GET /api/stream/:id/proxy?url= - Proxied content`);
  console.log(`    GET /api/movies                - Full movie catalog (IPTV format)`);
  console.log(`    GET /api/movies/stream?imdb=   - Extract stream by IMDB ID`);
  console.log(`    GET /api/movies/play?id=       - Extract stream by TMDB ID`);
  console.log(`    GET /api/build-catalog         - Rebuild catalog`);
  console.log(`    GET /api/status                - Cache status\n`);
  startRefreshScheduler();
  buildMovieCatalog();
});

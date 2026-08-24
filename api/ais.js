// Pelorus AIS relay — Vercel Function (Node runtime, WebSocket beta).
// browser (keyless sub) <-> THIS RELAY <-> wss://stream.aisstream.io
// The aisstream API key lives ONLY in AISSTREAM_API_KEY, never in the browser.
// This file is api/ais.js, so Vercel serves it at /api/ais
//   -> connect from the browser to  wss://<project>.vercel.app/api/ais

import http from 'http';
import { WebSocketServer, WebSocket } from 'ws';

const AISSTREAM_URL = 'wss://stream.aisstream.io/v0/stream';

// Only accept upgrades from the Pelorus origins. Without this the relay is an
// OPEN PROXY to your aisstream key — anyone could point an app at it.
const ALLOWED_ORIGINS = new Set([
  'https://www.neodesigner.com',
  'https://neodesigner.com',
]);

const server = http.createServer();
const wss = new WebSocketServer({ server });

wss.on('connection', (client, req) => {
  const origin = req.headers.origin;
  if (!ALLOWED_ORIGINS.has(origin)) {
    client.close(1008, 'origin not allowed');
    return;
  }

  const key = process.env.AISSTREAM_API_KEY;
  if (!key) {
    client.close(1011, 'relay missing AISSTREAM_API_KEY');
    return;
  }

  // Open upstream immediately; buffer the browser's sub until upstream is OPEN
  // (aisstream drops a socket that hasn't subscribed within ~3s of connecting).
  const upstream = new WebSocket(AISSTREAM_URL);
  let pendingSub = null;

  function forwardSub(sub) {
    if (!sub || !Array.isArray(sub.BoundingBoxes)) return;
    // Rebuild from known fields ONLY — never forward arbitrary client JSON.
    const framed = {
      APIKey: key,
      BoundingBoxes: sub.BoundingBoxes,
      FilterMessageTypes: Array.isArray(sub.FilterMessageTypes)
        ? sub.FilterMessageTypes
        : ['PositionReport'],
    };
    if (upstream.readyState === WebSocket.OPEN) {
      try { upstream.send(JSON.stringify(framed)); } catch {}
    } else {
      pendingSub = framed; // latest sub wins; flushed on upstream 'open'
    }
  }

  // Browser -> relay: each frame is a (keyless) subscription. Re-injecting the
  // key each time future-proofs Stage 11b (dynamic bbox re-subscribe on pan).
  client.on('message', (data) => {
    let sub;
    try { sub = JSON.parse(data.toString()); } catch { return; }
    forwardSub(sub);
  });

  upstream.on('open', () => {
    if (pendingSub) {
      try { upstream.send(JSON.stringify(pendingSub)); } catch {}
      pendingSub = null;
    }
  });

  // aisstream -> browser, verbatim TEXT so the client's JSON.parse(ev.data)
  // stays unchanged (raw Buffer would arrive as a Blob and break parsing).
  upstream.on('message', (data) => {
    if (client.readyState === WebSocket.OPEN) {
      try { client.send(data.toString()); } catch {}
    }
  });

  // Dumb, stateless teardown: if either leg drops, drop the other. The client
  // reconnects on its own backoff; a fresh instance opens a fresh upstream.
  const closeBoth = () => {
    try { client.close(); } catch {}
    try { upstream.close(); } catch {}
  };
  upstream.on('close', closeBoth);
  upstream.on('error', closeBoth);
  client.on('close', closeBoth);
  client.on('error', closeBoth);
});

export default server;

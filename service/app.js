const express = require('express');

const app = express();
const PORT = parseInt(process.env.PORT || '3000', 10);

const HOSTNAME = process.env.HOSTNAME || '';
const LATENCY_BASE_MS = parseInt(process.env.LATENCY_BASE_MS || '5', 10);
const LATENCY_JITTER_MS = parseInt(process.env.LATENCY_JITTER_MS || '5', 10);
const SLOW_LATENCY_MS = parseInt(process.env.SLOW_LATENCY_MS || '200', 10);
const SLOW_PROBABILITY = parseFloat(process.env.SLOW_PROBABILITY || '0');

let inflight = 0;
let totalRequests = 0;

app.get('/healthz', (req, res) => res.status(200).send('ok'));

app.get('/stats', (req, res) => {
  res.json({ hostname: HOSTNAME, inflight, total_requests: totalRequests });
});

app.get('/work', async (req, res) => {
  inflight++;
  totalRequests++;
  const slow = Math.random() < SLOW_PROBABILITY;
  const latency = slow
    ? SLOW_LATENCY_MS
    : LATENCY_BASE_MS + Math.floor(Math.random() * LATENCY_JITTER_MS);
  await new Promise((r) => setTimeout(r, latency));
  inflight--;
  res.json({ hostname: HOSTNAME, latency_ms: latency, slow });
});

app.listen(PORT, () => {
  console.log(`host=${HOSTNAME} port=${PORT} base=${LATENCY_BASE_MS}ms ` +
              `jitter=${LATENCY_JITTER_MS}ms slow_p=${SLOW_PROBABILITY}`);
});

const express = require('express');

const app = express();
const PORT = parseInt(process.env.PORT || '3000', 10);

const HOSTNAME = process.env.HOSTNAME || '';
const PROFILE = process.env.PROFILE || 'default';
const CPU_MS = parseInt(process.env.CPU_MS || '0', 10);
const SLEEP_MS = parseInt(process.env.SLEEP_MS || '0', 10);
const SLEEP_JITTER_MS = parseInt(process.env.SLEEP_JITTER_MS || '0', 10);

let inflight = 0;
let totalRequests = 0;

function busy(ms) {
  if (ms <= 0) return;
  const end = Date.now() + ms;
  let x = 0;
  while (Date.now() < end) {
    x = ((x ^ Math.imul(x | 1, 0x85ebca6b)) >>> 0) + 1;
  }
  return x;
}

app.get('/healthz', (req, res) => res.status(200).send('ok'));

app.get('/stats', (req, res) => {
  res.json({ hostname: HOSTNAME, profile: PROFILE, inflight, total_requests: totalRequests });
});

app.get('/work', async (req, res) => {
  inflight++;
  totalRequests++;
  busy(CPU_MS);
  if (SLEEP_MS > 0 || SLEEP_JITTER_MS > 0) {
    const sleep = SLEEP_MS + Math.floor(Math.random() * SLEEP_JITTER_MS);
    await new Promise((r) => setTimeout(r, sleep));
  }
  inflight--;
  res.set('X-Profile', PROFILE);
  res.json({ hostname: HOSTNAME, profile: PROFILE, cpu_ms: CPU_MS, sleep_ms: SLEEP_MS });
});

app.listen(PORT, () => {
  console.log(`host=${HOSTNAME} profile=${PROFILE} cpu=${CPU_MS}ms sleep=${SLEEP_MS}ms`);
});

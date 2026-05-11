import path from 'path';
import Piscina from 'piscina';
import express, { type Request, type Response } from 'express';

const app = express();
const PORT = parseInt(process.env.PORT || '3000', 10);

const HOSTNAME = process.env.HOSTNAME || '';
const WORKER_POOL_SIZE = parseInt(process.env.WORKER_POOL_SIZE || '1', 10);
const WORK_TYPE = (process.env.WORK_TYPE || 'cpu').toLowerCase();
const WORK_DURATION_MS = parseInt(process.env.WORK_DURATION_MS || '0', 10); // In ms
const WORK_DURATION_SD_MS = parseInt(process.env.WORK_DURATION_SD_MS || '0', 10); // In ms

let inflight = 0;
let totalRequests = 0;

const pool = new Piscina({
  filename: path.join(__dirname, 'worker_task.js'),
  maxThreads: WORKER_POOL_SIZE,
  minThreads: WORKER_POOL_SIZE
});

function normalSample(mean: number, standardDeviation: number): number {
  if (standardDeviation <= 0) return mean;
  // Box-Muller transform.
  const u1 = Math.max(Number.EPSILON, Math.random());
  const u2 = Math.random(); 
  const z0 = Math.sqrt(-2.0 * Math.log(u1)) * Math.cos(2.0 * Math.PI * u2);
  return mean + z0 * standardDeviation;
}

app.get('/healthz', (_req: Request, res: Response) => res.status(200).send('ok'));

app.get('/stats', (_req: Request, res: Response) => {
  res.json({ hostname: HOSTNAME, work_type: WORK_TYPE, inflight, total_requests: totalRequests });
});

app.get('/work', async (_req: Request, res: Response) => {
  inflight++;
  totalRequests++;
  const duration = Math.max(0, Math.round(normalSample(WORK_DURATION_MS, WORK_DURATION_SD_MS)));
  await pool.run({ type: WORK_TYPE, duration }, { name: 'runWork' });
  inflight--;
  res.set('X-Work-Type', WORK_TYPE);
  res.json({ hostname: HOSTNAME, work_type: WORK_TYPE, duration_ms: duration });
});

app.listen(PORT, () => {
  console.log(
    `host=${HOSTNAME} work_type=${WORK_TYPE} ` +
    `duration=${WORK_DURATION_MS}ms duration_sd=${WORK_DURATION_SD_MS}ms ` +
    `worker_pool=${WORKER_POOL_SIZE}`
  );
});

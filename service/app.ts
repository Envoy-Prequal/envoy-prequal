import express, { type Request, type Response } from 'express';
import cpuWork from './work/cpu';
import ramWork from './work/ram';
import cpuRamWork from './work/cpu_ram';
import ioWork from './work/io';

const app = express();
const PORT = parseInt(process.env.PORT || '3000', 10);

const HOSTNAME = process.env.HOSTNAME || '';
const WORK_TYPE = (process.env.WORK_TYPE || 'cpu').toLowerCase();
const WORK_DURATION_MS = parseInt(process.env.WORK_DURATION_MS || '0', 10); // In ms
const WORK_DURATION_SD_MS = parseInt(process.env.WORK_DURATION_SD_MS || '0', 10); // In ms

let inflight = 0;
let totalRequests = 0;

type WorkFn = (duration: number) => any | Promise<any>;

const workByType: Record<string, WorkFn> = {
  cpu: cpuWork,
  ram: ramWork,
  cpu_ram: cpuRamWork,
  io: ioWork
};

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
  const work = workByType[WORK_TYPE] ?? cpuWork;
  const duration = normalSample(WORK_DURATION_MS, WORK_DURATION_SD_MS);
  await work(duration);
  inflight--;
  res.set('X-Work-Type', WORK_TYPE);
  res.json({ hostname: HOSTNAME, work_type: WORK_TYPE, duration_ms: duration });
});

app.listen(PORT, () => {
  console.log(`host=${HOSTNAME} work_type=${WORK_TYPE} duration=${WORK_DURATION_MS}ms duration_sd=${WORK_DURATION_SD_MS}ms`);
});

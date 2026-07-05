import path from 'path';
import Piscina from 'piscina';
import express, { type Request, type Response } from 'express';

const app = express();
const PORT = parseInt(process.env.PORT || '3000', 10);

const HOSTNAME = process.env.HOSTNAME || '';
const WORKER_POOL_SIZE = parseInt(process.env.WORKER_POOL_SIZE || '1', 10);
const HASH_CALCULATIONS = parseInt(process.env.HASH_CALCULATIONS || '0', 10);
const HASH_CALCULATIONS_SD = parseInt(process.env.HASH_CALCULATIONS_SD || '0', 10);
const IO_OPERATIONS = parseInt(process.env.IO_OPERATIONS || '0', 10);
const IO_OPERATIONS_SD = parseInt(process.env.IO_OPERATIONS_SD || '0', 10);
const RANDOM_ARRAY_ACCESSES = parseInt(process.env.RANDOM_ARRAY_ACCESSES || '0', 10);
const RANDOM_ARRAY_ACCESSES_SD = parseInt(process.env.RANDOM_ARRAY_ACCESSES_SD || '0', 10);
// Fan-out: when FANOUT_DEGREE>0, a (non-leaf) /work request issues this many parallel
// sub-requests back through the load balancer to leaf workers and waits for all of them, so
// request latency becomes the max over the fan-out — the "tail at scale" regime where the
// LB's per-pick tail-avoidance compounds. Leaf calls carry ?leaf=1 so they don't recurse.
const FANOUT_DEGREE = parseInt(process.env.FANOUT_DEGREE || '0', 10);
const FANOUT_TARGET = process.env.FANOUT_TARGET || 'http://ingress:10000/work?leaf=1';
// Sidecar-mesh: sub-requests go through the pod's OWN caller listener, whose routes match
// on x-proc-type. FANOUT_PROC_TYPE stamps the header so leaves come from that capability
// subset (the root's own, in the same-cap design).
const FANOUT_PROC_TYPE = process.env.FANOUT_PROC_TYPE || '';
const FANOUT_INIT: RequestInit | undefined = FANOUT_PROC_TYPE
  ? { headers: { 'x-proc-type': FANOUT_PROC_TYPE } }
  : undefined;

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

function sampleCount(mean: number, standardDeviation: number): number {
  return Math.max(0, Math.round(normalSample(mean, standardDeviation)));
}

app.get('/healthz', (_req: Request, res: Response) => res.status(200).send('ok'));

app.get('/stats', (_req: Request, res: Response) => {
  res.json({
    hostname: HOSTNAME,
    inflight,
    total_requests: totalRequests,
    workload: {
      hash_calculations: HASH_CALCULATIONS,
      hash_calculations_sd: HASH_CALCULATIONS_SD,
      io_operations: IO_OPERATIONS,
      io_operations_sd: IO_OPERATIONS_SD,
      random_array_accesses: RANDOM_ARRAY_ACCESSES,
      random_array_accesses_sd: RANDOM_ARRAY_ACCESSES_SD
    }
  });
});

app.get('/work', async (req: Request, res: Response) => {
  inflight++;
  totalRequests++;
  const startedAt = Date.now();
  const isLeaf = req.query.leaf === '1';
  try {
    if (FANOUT_DEGREE > 0 && !isLeaf) {
      // Root: fan out to FANOUT_DEGREE leaves through the LB and wait for all of them. A slow
      // leaf is bounded by the ingress route timeout, which surfaces here as a non-2xx -> throw.
      const calls = Array.from({ length: FANOUT_DEGREE }, () =>
        fetch(FANOUT_TARGET, FANOUT_INIT).then((r) => {
          if (!r.ok) throw new Error(`leaf ${r.status}`);
          return r.json();
        })
      );
      await Promise.all(calls);
      res.json({ hostname: HOSTNAME, fanout: FANOUT_DEGREE, latency_ms: Date.now() - startedAt });
    } else {
      // Leaf (or no fan-out): do the simulated work.
      const hashCalculations = sampleCount(HASH_CALCULATIONS, HASH_CALCULATIONS_SD);
      const ioOperations = sampleCount(IO_OPERATIONS, IO_OPERATIONS_SD);
      const randomArrayAccesses = sampleCount(RANDOM_ARRAY_ACCESSES, RANDOM_ARRAY_ACCESSES_SD);
      await pool.run({ hashCalculations, ioOperations, randomArrayAccesses }, { name: 'runWork' });
      res.json({
        hostname: HOSTNAME,
        hash_calculations: hashCalculations,
        io_operations: ioOperations,
        random_array_accesses: randomArrayAccesses,
        latency_ms: Date.now() - startedAt
      });
    }
  } catch (err) {
    res.status(502).json({ error: String(err) });
  } finally {
    inflight--;
  }
});

app.listen(PORT, () => {
  console.log(
    `host=${HOSTNAME} worker_pool=${WORKER_POOL_SIZE} ` +
    `hash_calculations=${HASH_CALCULATIONS} hash_calculations_sd=${HASH_CALCULATIONS_SD} ` +
    `io_operations=${IO_OPERATIONS} io_operations_sd=${IO_OPERATIONS_SD} ` +
    `random_array_accesses=${RANDOM_ARRAY_ACCESSES} random_array_accesses_sd=${RANDOM_ARRAY_ACCESSES_SD}`
  );
});

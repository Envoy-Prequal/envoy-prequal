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
const DATABASE_QUERIES = parseInt(process.env.DATABASE_QUERIES || '0', 10);
const DATABASE_QUERIES_SD = parseInt(process.env.DATABASE_QUERIES_SD || '0', 10);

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
      random_array_accesses_sd: RANDOM_ARRAY_ACCESSES_SD,
      database_queries: DATABASE_QUERIES,
      database_queries_sd: DATABASE_QUERIES_SD
    }
  });
});

app.get('/work', async (_req: Request, res: Response) => {
  inflight++;
  totalRequests++;
  const startedAt = Date.now();
  const hashCalculations = sampleCount(HASH_CALCULATIONS, HASH_CALCULATIONS_SD);
  const ioOperations = sampleCount(IO_OPERATIONS, IO_OPERATIONS_SD);
  const randomArrayAccesses = sampleCount(RANDOM_ARRAY_ACCESSES, RANDOM_ARRAY_ACCESSES_SD);
  const databaseQueries = sampleCount(DATABASE_QUERIES, DATABASE_QUERIES_SD);
  await pool.run(
    {
      hashCalculations,
      ioOperations,
      randomArrayAccesses,
      databaseQueries
    },
    { name: 'runWork' }
  );
  inflight--;
  const latencyMs = Date.now() - startedAt;
  res.json({
    hostname: HOSTNAME,
    hash_calculations: hashCalculations,
    io_operations: ioOperations,
    random_array_accesses: randomArrayAccesses,
    database_queries: databaseQueries,
    latency_ms: latencyMs
  });
});

app.listen(PORT, () => {
  console.log(
    `host=${HOSTNAME} worker_pool=${WORKER_POOL_SIZE} ` +
    `hash_calculations=${HASH_CALCULATIONS} hash_calculations_sd=${HASH_CALCULATIONS_SD} ` +
    `io_operations=${IO_OPERATIONS} io_operations_sd=${IO_OPERATIONS_SD} ` +
    `random_array_accesses=${RANDOM_ARRAY_ACCESSES} random_array_accesses_sd=${RANDOM_ARRAY_ACCESSES_SD} ` +
    `database_queries=${DATABASE_QUERIES} database_queries_sd=${DATABASE_QUERIES_SD}`
  );
});

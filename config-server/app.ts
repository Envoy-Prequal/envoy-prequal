import express, { type Request, type Response } from 'express';
import fs from 'fs';
import yaml from 'js-yaml';

const app = express();
app.use(express.json());

const PORT = parseInt(process.env['PORT'] ?? '8080', 10);
const CDS_PATH = process.env['CDS_PATH'] ?? '/etc/envoy/cds.yaml';

interface LbConfig {
  '@type': string;
  q_rif?: number;
  probe_rate?: number;
  pool_size?: number;
  max_age_ms?: number;
  b_reuse?: number;
  r_remove?: number;
}

interface CdsDocument {
  resources: Array<{
    load_balancing_policy: {
      policies: Array<{
        typed_extension_config: {
          typed_config: {
            lb_config: LbConfig;
          };
        };
      }>;
    };
  }>;
}

const FLOAT_FIELDS = ['q_rif', 'probe_rate', 'b_reuse', 'r_remove'] as const;
const UINT_FIELDS = ['pool_size', 'max_age_ms'] as const;
type FloatField = typeof FLOAT_FIELDS[number];
type UintField = typeof UINT_FIELDS[number];
const ALL_FIELDS: ReadonlyArray<string> = [...FLOAT_FIELDS, ...UINT_FIELDS];

function readCds(): CdsDocument {
  return yaml.load(fs.readFileSync(CDS_PATH, 'utf8')) as CdsDocument;
}

function getLbConfig(doc: CdsDocument): LbConfig {
  const lb = doc.resources[0]?.load_balancing_policy?.policies[0]
    ?.typed_extension_config?.typed_config?.lb_config;
  if (!lb) throw new Error('lb_config not found in cds.yaml');
  return lb;
}

function writeCds(doc: CdsDocument): void {
  fs.writeFileSync(CDS_PATH, yaml.dump(doc, { noRefs: true }));
}

app.get('/config', (_req: Request, res: Response) => {
  try {
    const { '@type': _, ...fields } = getLbConfig(readCds());
    res.json(fields);
  } catch (err) {
    res.status(500).json({ error: String(err) });
  }
});

app.patch('/config', (req: Request, res: Response) => {
  const body = req.body as Record<string, unknown>;

  const unknown = Object.keys(body).filter(k => !ALL_FIELDS.includes(k));
  if (unknown.length > 0) {
    res.status(400).json({ error: `unknown fields: ${unknown.join(', ')}` });
    return;
  }

  for (const field of FLOAT_FIELDS) {
    if (field in body && typeof body[field] !== 'number') {
      res.status(400).json({ error: `${field} must be a number` });
      return;
    }
  }
  for (const field of UINT_FIELDS) {
    const val = body[field];
    if (field in body && (typeof val !== 'number' || !Number.isInteger(val) || val < 0)) {
      res.status(400).json({ error: `${field} must be a non-negative integer` });
      return;
    }
  }

  try {
    const doc = readCds();
    const config = getLbConfig(doc);
    for (const field of FLOAT_FIELDS) {
      if (field in body) config[field] = body[field] as number;
    }
    for (const field of UINT_FIELDS) {
      if (field in body) config[field] = body[field] as number;
    }
    writeCds(doc);
    const { '@type': _, ...fields } = config;
    res.json(fields);
  } catch (err) {
    res.status(500).json({ error: String(err) });
  }
});

app.listen(PORT, () => {
  console.log(`config-server listening on :${PORT}, cds_path=${CDS_PATH}`);
});
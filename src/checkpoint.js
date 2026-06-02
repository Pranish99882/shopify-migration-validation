import { mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

export const RUN_DIR = join(process.cwd(), 'output', 'run');
const CHECKPOINT_FILE = join(RUN_DIR, 'checkpoint.json');
const MISSING_ORDERS_FILE = join(RUN_DIR, 'missing-orders.txt');

export function getRunConfig() {
  return {
    orderDateFrom: process.env.ORDER_DATE_FROM ?? '',
    orderDateTo: process.env.ORDER_DATE_TO ?? '',
    orderLimit: Number(process.env.ORDER_LIMIT || 0),
    shopifyShop: process.env.SHOPIFY_SHOP ?? '',
    dbChunkSize: Number(process.env.DB_CHUNK_SIZE || 5000),
  };
}

function configMatches(checkpoint, config) {
  return (
    checkpoint.orderDateFrom === config.orderDateFrom
    && checkpoint.orderDateTo === config.orderDateTo
    && checkpoint.orderLimit === config.orderLimit
    && checkpoint.shopifyShop === config.shopifyShop
    && checkpoint.dbChunkSize === config.dbChunkSize
  );
}

export async function clearRunState() {
  await rm(RUN_DIR, { recursive: true, force: true });
}

export async function loadCheckpoint() {
  try {
    const raw = await readFile(CHECKPOINT_FILE, 'utf8');
    return JSON.parse(raw);
  } catch {
    return null;
  }
}

export async function saveCheckpoint(checkpoint) {
  checkpoint.updatedAt = new Date().toISOString();
  const tempPath = `${CHECKPOINT_FILE}.tmp`;
  await writeFile(tempPath, JSON.stringify(checkpoint, null, 2));
  await rename(tempPath, CHECKPOINT_FILE);
}

export async function initCheckpoint({ config }) {
  await mkdir(RUN_DIR, { recursive: true });

  const checkpoint = {
    version: 2,
    status: 'in_progress',
    startedAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
    lastRunStartedAt: null,
    lastRunEndedAt: null,
    lastRunDurationMs: 0,
    accumulatedDurationMs: 0,
    processedCount: 0,
    missingCount: 0,
    errorCount: 0,
    cursor: {
      lastOrderDate: null,
      lastOrderId: null,
    },
    ...config,
    missingPath: MISSING_ORDERS_FILE,
  };

  await saveCheckpoint(checkpoint);
  await writeFile(MISSING_ORDERS_FILE, '');

  return checkpoint;
}

export async function resolveRunState({ fresh }) {
  const config = getRunConfig();
  let checkpoint = await loadCheckpoint();

  if (fresh) {
    await clearRunState();
    checkpoint = null;
  } else if (checkpoint && !configMatches(checkpoint, config)) {
    console.log('Checkpoint config differs from .env — starting a new run (use --fresh to clear explicitly).');
    await clearRunState();
    checkpoint = null;
  }

  return { config, checkpoint };
}

export function getRunOutputPaths(checkpoint) {
  return {
    missingPath: checkpoint.missingPath,
  };
}

export async function markRunCompleted(checkpoint) {
  checkpoint.status = 'completed';
  await saveCheckpoint(checkpoint);
}

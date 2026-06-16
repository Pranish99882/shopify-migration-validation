import { mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { getMonthOutputPaths, RUN_DIR, splitIntoMonths } from './month-range.js';

export { RUN_DIR };
const CHECKPOINT_FILE = join(RUN_DIR, 'checkpoint.json');
export const CHECKPOINT_VERSION = 3;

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
    checkpoint.version === CHECKPOINT_VERSION
    && checkpoint.orderDateFrom === config.orderDateFrom
    && checkpoint.orderDateTo === config.orderDateTo
    && checkpoint.orderLimit === config.orderLimit
    && checkpoint.shopifyShop === config.shopifyShop
    && checkpoint.dbChunkSize === config.dbChunkSize
  );
}

export function createMonthState(month) {
  const paths = getMonthOutputPaths(month.key);

  return {
    key: month.key,
    from: month.from,
    to: month.to,
    processedCount: 0,
    missingCount: 0,
    errorCount: 0,
    cursor: {
      lastOrderDate: null,
      lastOrderId: null,
    },
    foundPath: paths.foundPath,
    missingPath: paths.missingPath,
  };
}

export async function clearRunState({ preserveOutput = true } = {}) {
  if (preserveOutput) {
    await rm(CHECKPOINT_FILE, { force: true });
    return;
  }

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

  const months = splitIntoMonths(config.orderDateFrom, config.orderDateTo);
  if (!months.length) {
    throw new Error('ORDER_DATE_FROM / ORDER_DATE_TO must define at least one month.');
  }

  const checkpoint = {
    version: CHECKPOINT_VERSION,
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
    months,
    currentMonthIndex: 0,
    completedMonthKeys: [],
    monthState: createMonthState(months[0]),
    ...config,
  };

  await saveCheckpoint(checkpoint);
  return checkpoint;
}

export async function resolveRunState({ fresh }) {
  const config = getRunConfig();
  let checkpoint = await loadCheckpoint();

  if (fresh) {
    await clearRunState({ preserveOutput: true });
    checkpoint = null;
  } else if (checkpoint && !configMatches(checkpoint, config)) {
    console.log('Checkpoint config differs from .env — starting a new run (existing output files are kept).');
    await clearRunState({ preserveOutput: true });
    checkpoint = null;
  }

  return { config, checkpoint };
}

export function getRunOutputPaths(monthState) {
  return {
    foundPath: monthState.foundPath,
    missingPath: monthState.missingPath,
  };
}

export function getCurrentMonth(checkpoint) {
  return checkpoint.months[checkpoint.currentMonthIndex] ?? null;
}

export function advanceToNextMonth(checkpoint) {
  const currentMonth = getCurrentMonth(checkpoint);
  if (!currentMonth) {
    return false;
  }

  checkpoint.completedMonthKeys.push(currentMonth.key);
  checkpoint.currentMonthIndex += 1;

  const nextMonth = getCurrentMonth(checkpoint);
  if (!nextMonth) {
    return false;
  }

  checkpoint.monthState = createMonthState(nextMonth);
  return true;
}

export async function markRunCompleted(checkpoint) {
  checkpoint.status = 'completed';
  await saveCheckpoint(checkpoint);
}

import 'dotenv/config';
import { join } from 'node:path';
import { createDbPool, fetchOrdersChunk, mapOrders } from './db.js';
import {
  getRunOutputPaths,
  initCheckpoint,
  markRunCompleted,
  resolveRunState,
  saveCheckpoint,
} from './checkpoint.js';
import { openOutputLogs } from './order-id-log.js';
import { checkOrdersInShopify } from './shopify.js';

function requireEnv(name) {
  const value = process.env[name];
  if (!value) {
    throw new Error(`Missing required env var: ${name}`);
  }
  return value;
}

function formatDuration(ms) {
  const totalSeconds = Math.floor(ms / 1000);
  const hours = Math.floor(totalSeconds / 3600);
  const minutes = Math.floor((totalSeconds % 3600) / 60);
  const seconds = totalSeconds % 60;
  return `${hours}h ${minutes}m ${seconds}s`;
}

function printSummary({ checkpoint, runTotals, output, timing }) {
  const { found, missing, errors } = runTotals;

  console.log('\n=== Order availability check ===');
  console.log(`Processed (all runs): ${checkpoint.processedCount}`);
  console.log(`Missing (all runs):   ${checkpoint.missingCount}`);
  console.log(`Errors (all runs):    ${checkpoint.errorCount}`);
  console.log(`Started at:           ${timing.startedAt}`);
  console.log(`Ended at:             ${timing.endedAt}`);
  console.log(`Duration (this run):  ${formatDuration(timing.thisRunDurationMs)}`);
  console.log(`Duration (all runs):  ${formatDuration(timing.accumulatedDurationMs)}`);
  console.log(`Checked this run:     ${found + missing + errors}`);
  console.log(`Found in Shopify:    ${found}`);
  console.log(`Missing in Shopify:  ${missing}`);
  console.log(`Errors:              ${errors}`);

  if (missing > 0) {
    console.log('\nMissing order IDs (sample):');
    console.log('  See text file for full list.');
  }

  if (errors > 0) {
    console.log('\nErrors (sample):');
    console.log('  See terminal logs for per-batch errors.');
  }

  console.log(`\nMissing orders file: ${output.missingPath}`);
}

function setupShutdownHandler(checkpoint, syncCheckpoint) {
  const shutdown = async (signal) => {
    console.log(`\n${signal} received — saving checkpoint...`);
    try {
      checkpoint.status = 'in_progress';
      await syncCheckpoint({ finalize: true });
      console.log('Checkpoint saved. Run `npm run check` again to resume.');
    } catch (error) {
      console.error('Failed to save checkpoint:', error.message);
    }
    process.exit(signal === 'SIGINT' ? 130 : 1);
  };

  process.once('SIGINT', () => shutdown('SIGINT'));
  process.once('SIGTERM', () => shutdown('SIGTERM'));
}

async function main() {
  const fresh = process.argv.includes('--fresh');
  const { config, checkpoint: existingCheckpoint } = await resolveRunState({ fresh });

  let checkpoint = existingCheckpoint;
  const runStartedAtMs = Date.now();
  const runStartedAtIso = new Date(runStartedAtMs).toISOString();
  const baseAccumulatedDurationMs = checkpoint?.accumulatedDurationMs ?? 0;
  let runFinalized = false;
  let runFound = 0;
  let runMissing = 0;
  let runErrors = 0;

  if (!checkpoint) {
    checkpoint = await initCheckpoint({ config });
    console.log('Started new run (checkpoint created).');
  } else if (checkpoint.status === 'completed') {
    console.log('Previous run already completed. Use --fresh to start over.');
    return;
  } else {
    console.log(`Resuming run started at ${checkpoint.startedAt}`);
  }

  requireEnv('SHOPIFY_ACCESS_TOKEN');
  requireEnv('SHOPIFY_SHOP');
  requireEnv('DB_HOST');
  requireEnv('DB_USER');
  requireEnv('DB_PASSWORD');
  requireEnv('DB_NAME');

  const output = await openOutputLogs({
    ...getRunOutputPaths(checkpoint),
    truncate: checkpoint.processedCount === 0,
  });

  console.log(`Appending missing results to:\n  ${output.missingPath}`);
  console.log(`Run started at: ${runStartedAtIso}`);

  const syncCheckpoint = async ({ finalize = false } = {}) => {
    await output.missingLog.flush();
    checkpoint.lastRunStartedAt = runStartedAtIso;
    checkpoint.lastRunDurationMs = Date.now() - runStartedAtMs;
    if (finalize && !runFinalized) {
      checkpoint.lastRunEndedAt = new Date().toISOString();
      checkpoint.accumulatedDurationMs = baseAccumulatedDurationMs + checkpoint.lastRunDurationMs;
      runFinalized = true;
    }
    await saveCheckpoint(checkpoint);
  };

  setupShutdownHandler(checkpoint, syncCheckpoint);

  console.log('Checking Shopify availability...');
  const chunkSize = Number(process.env.DB_CHUNK_SIZE || config.dbChunkSize || 5000);
  const from = process.env.ORDER_DATE_FROM;
  const to = process.env.ORDER_DATE_TO;

  const { pool, close } = await createDbPool();
  try {
    while (true) {
      const rows = await fetchOrdersChunk(pool, {
        from,
        to,
        chunkSize,
        lastOrderDate: checkpoint.cursor.lastOrderDate,
        lastOrderId: checkpoint.cursor.lastOrderId,
      });

      if (!rows.length) {
        break;
      }

      const orders = mapOrders(rows);
      const result = await checkOrdersInShopify(orders, {
        outputLog: {
          missingLog: output.missingLog,
        },
      });

      runFound += result.foundCount;
      runMissing += result.missing.length;
      runErrors += result.errors.length;

      checkpoint.processedCount += orders.length;
      checkpoint.missingCount += result.missing.length;
      checkpoint.errorCount += result.errors.length;
      checkpoint.cursor.lastOrderDate = orders[orders.length - 1].orderDate;
      checkpoint.cursor.lastOrderId = orders[orders.length - 1].orderId;

      await syncCheckpoint();
      console.log(`Chunk processed: ${orders.length} rows | total processed: ${checkpoint.processedCount}`);
    }
  } finally {
    await close();
  }

  await syncCheckpoint({ finalize: true });
  await markRunCompleted(checkpoint);
  console.log('Run completed. Checkpoint marked complete.');

  printSummary({
    checkpoint,
    runTotals: { found: runFound, missing: runMissing, errors: runErrors },
    output,
    timing: {
      startedAt: runStartedAtIso,
      endedAt: checkpoint.lastRunEndedAt ?? new Date().toISOString(),
      thisRunDurationMs: checkpoint.lastRunDurationMs,
      accumulatedDurationMs: checkpoint.accumulatedDurationMs,
    },
  });
}

main().catch(async (error) => {
  console.error(error.message);
  process.exit(1);
});

import 'dotenv/config';
import { createDbPool, fetchOrdersChunk, mapOrders } from './db.js';
import {
  getCurrentMonth,
  getRunOutputPaths,
  initCheckpoint,
  markRunCompleted,
  resolveRunState,
  saveCheckpoint,
  advanceToNextMonth,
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

function printSummary({ checkpoint, runTotals, timing }) {
  const { found, missing, errors } = runTotals;

  console.log('\n=== Order availability check ===');
  console.log(`Date range:           ${checkpoint.orderDateFrom} -> ${checkpoint.orderDateTo}`);
  console.log(`Months in run:        ${checkpoint.months.length}`);
  console.log(`Months completed:     ${checkpoint.completedMonthKeys.length}`);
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
    console.log('\nMissing order IDs: see per-month *-missing.txt files.');
  }

  if (errors > 0) {
    console.log('\nErrors: see terminal logs for per-batch errors.');
  }

  console.log('\nOutput files (per month):');
  for (const month of checkpoint.months) {
    const suffix = checkpoint.completedMonthKeys.includes(month.key) ? '' : ' (in progress or pending)';
    console.log(`  ${month.key}-found.txt / ${month.key}-missing.txt${suffix}`);
  }
}

async function processMonth({
  checkpoint,
  monthState,
  chunkSize,
  pool,
  syncCheckpoint,
}) {
  const output = await openOutputLogs({
    ...getRunOutputPaths(monthState),
    truncate: monthState.processedCount === 0,
  });

  console.log(`\n--- ${monthState.key}: ${monthState.from} -> ${monthState.to} ---`);
  console.log(`Found file:   ${output.foundPath}`);
  console.log(`Missing file: ${output.missingPath}`);

  let monthFound = 0;
  let monthMissing = 0;
  let monthErrors = 0;

  while (true) {
    const rows = await fetchOrdersChunk(pool, {
      from: monthState.from,
      to: monthState.to,
      chunkSize,
      lastOrderDate: monthState.cursor.lastOrderDate,
      lastOrderId: monthState.cursor.lastOrderId,
    });

    if (!rows.length) {
      break;
    }

    const orders = mapOrders(rows);
    const result = await checkOrdersInShopify(orders, {
      outputLog: {
        foundLog: output.foundLog,
        missingLog: output.missingLog,
      },
    });

    if (result.errors.length > 0) {
      await output.foundLog.flush();
      await output.missingLog.flush();
      await saveCheckpoint(checkpoint);
      throw new Error(
        `Stopping run during ${monthState.key}: ${result.errors.length} order checks failed in this chunk. Retry to resume this month from the last completed chunk.`,
      );
    }

    monthFound += result.foundCount;
    monthMissing += result.missing.length;
    monthErrors += result.errors.length;

    monthState.processedCount += orders.length;
    monthState.missingCount += result.missing.length;
    monthState.errorCount += result.errors.length;
    monthState.cursor.lastOrderDate = orders[orders.length - 1].orderDate;
    monthState.cursor.lastOrderId = orders[orders.length - 1].orderId;

    checkpoint.processedCount += orders.length;
    checkpoint.missingCount += result.missing.length;
    checkpoint.errorCount += result.errors.length;

    await syncCheckpoint({ output });
    console.log(
      `  ${monthState.key} chunk: ${orders.length} rows | month processed: ${monthState.processedCount}`,
    );
  }

  await output.foundLog.flush();
  await output.missingLog.flush();

  console.log(
    `Month ${monthState.key} complete: ${monthState.processedCount} processed, ${monthState.missingCount} missing.`,
  );

  return { found: monthFound, missing: monthMissing, errors: monthErrors };
}

function setupShutdownHandler(checkpoint, getSyncCheckpoint) {
  const shutdown = async (signal) => {
    console.log(`\n${signal} received — saving checkpoint...`);
    try {
      checkpoint.status = 'in_progress';
      await getSyncCheckpoint()({ finalize: true });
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
  let latestOutput = null;

  if (!checkpoint) {
    checkpoint = await initCheckpoint({ config });
    console.log(`Started new run across ${checkpoint.months.length} month(s).`);
  } else if (checkpoint.status === 'completed') {
    console.log('Previous run already completed. Use --fresh to start over.');
    return;
  } else {
    const currentMonth = getCurrentMonth(checkpoint);
    console.log(
      `Resuming run started at ${checkpoint.startedAt} — month ${checkpoint.currentMonthIndex + 1}/${checkpoint.months.length} (${currentMonth?.key ?? 'done'}).`,
    );
  }

  requireEnv('SHOPIFY_ACCESS_TOKEN');
  requireEnv('SHOPIFY_SHOP');
  requireEnv('DB_HOST');
  requireEnv('DB_USER');
  requireEnv('DB_PASSWORD');
  requireEnv('DB_NAME');

  console.log(`Run started at: ${runStartedAtIso}`);
  console.log(`Overall range: ${checkpoint.orderDateFrom} -> ${checkpoint.orderDateTo}`);

  const syncCheckpoint = async ({ finalize = false, output = latestOutput } = {}) => {
    if (output) {
      await output.foundLog.flush();
      await output.missingLog.flush();
    }

    checkpoint.lastRunStartedAt = runStartedAtIso;
    checkpoint.lastRunDurationMs = Date.now() - runStartedAtMs;
    if (finalize && !runFinalized) {
      checkpoint.lastRunEndedAt = new Date().toISOString();
      checkpoint.accumulatedDurationMs = baseAccumulatedDurationMs + checkpoint.lastRunDurationMs;
      runFinalized = true;
    }
    await saveCheckpoint(checkpoint);
  };

  setupShutdownHandler(checkpoint, () => syncCheckpoint);

  console.log('Checking Shopify availability...');
  const chunkSize = Number(process.env.DB_CHUNK_SIZE || config.dbChunkSize || 5000);

  const { pool, close } = await createDbPool();
  try {
    while (checkpoint.currentMonthIndex < checkpoint.months.length) {
      const monthTotals = await processMonth({
        checkpoint,
        monthState: checkpoint.monthState,
        chunkSize,
        pool,
        syncCheckpoint: async (options) => {
          latestOutput = options.output;
          await syncCheckpoint(options);
        },
      });

      runFound += monthTotals.found;
      runMissing += monthTotals.missing;
      runErrors += monthTotals.errors;

      const hasNextMonth = advanceToNextMonth(checkpoint);
      await syncCheckpoint({ finalize: false });

      if (!hasNextMonth) {
        break;
      }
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

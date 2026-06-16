const SHOPIFY_ORDERS_BATCH_QUERY = `
query FindOrdersByName($query: String!, $first: Int!) {
  orders(first: $first, query: $query) {
    edges {
      node {
        name
      }
    }
  }
}
`;

const DEFAULT_BATCH_SIZE = 50;
const DEFAULT_CHECKPOINT_EVERY = 5;
const DEFAULT_MAX_RETRIES = 3;
const DEFAULT_RETRY_BASE_MS = 1000;

const RETRYABLE_NETWORK_CODES = new Set([
  'ECONNRESET',
  'ECONNREFUSED',
  'ETIMEDOUT',
  'ENOTFOUND',
  'EAI_AGAIN',
  'UND_ERR_CONNECT_TIMEOUT',
  'UND_ERR_SOCKET',
  'UND_ERR_HEADERS_TIMEOUT',
]);

function getShopifyConfig() {
  const shop = process.env.SHOPIFY_SHOP;
  const token = process.env.SHOPIFY_ACCESS_TOKEN;
  const apiVersion = process.env.SHOPIFY_API_VERSION || '2024-04';

  if (!shop || !token) {
    throw new Error('SHOPIFY_SHOP and SHOPIFY_ACCESS_TOKEN must be set in .env');
  }

  return {
    endpoint: `https://${shop}/admin/api/${apiVersion}/graphql.json`,
    token,
  };
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function chunk(items, size) {
  const batches = [];

  for (let i = 0; i < items.length; i += size) {
    batches.push(items.slice(i, i + size));
  }

  return batches;
}

// DB stores numeric IDs (e.g. 4336915); Shopify may use an M prefix (e.g. M4336915).
// Strip a leading M so both formats compare as the same order.
function normalizeOrderId(orderId) {
  const value = String(orderId).trim();

  if (/^M/i.test(value)) {
    return value.slice(1);
  }

  return value;
}

function getShopifyOrderNameVariants(orderId) {
  const normalized = normalizeOrderId(orderId);
  return [...new Set([normalized, `M${normalized}`])];
}

function buildShopifyOrderSearchQuery(orderId) {
  return getShopifyOrderNameVariants(orderId)
    .map((name) => `name:'${name}'`)
    .join(' OR ');
}

function buildBatchSearchQuery(orderIds) {
  return orderIds.map((orderId) => buildShopifyOrderSearchQuery(orderId)).join(' OR ');
}

function shopifyNameToOrderId(name) {
  return normalizeOrderId(name);
}

function formatError(error) {
  const cause = error?.cause;
  if (cause?.code || cause?.message) {
    const causeCode = cause.code ? `${cause.code}` : 'cause';
    const causeMessage = cause.message ?? String(cause);
    return `${error.message} (${causeCode}: ${causeMessage})`;
  }

  return error.message;
}

function isRetryableShopifyError(error) {
  const code = error?.cause?.code ?? error?.code;
  if (code && RETRYABLE_NETWORK_CODES.has(code)) {
    return true;
  }

  const message = error?.message ?? '';
  if (message === 'fetch failed') {
    return true;
  }

  const httpMatch = message.match(/Shopify HTTP (\d+)/);
  if (httpMatch) {
    const status = Number(httpMatch[1]);
    return status === 429 || status === 502 || status === 503 || status === 504;
  }

  if (message.includes('Throttled') || message.includes('THROTTLED')) {
    return true;
  }

  return false;
}

async function withRetry(fn, { maxRetries, baseDelayMs, label }) {
  let lastError;

  for (let attempt = 0; attempt <= maxRetries; attempt++) {
    try {
      return await fn();
    } catch (error) {
      lastError = error;

      if (attempt === maxRetries || !isRetryableShopifyError(error)) {
        throw error;
      }

      const delayMs = baseDelayMs * (2 ** attempt);
      console.warn(
        `  ${label} failed (${formatError(error)}), retrying in ${delayMs}ms (${attempt + 1}/${maxRetries})...`,
      );
      await sleep(delayMs);
    }
  }

  throw lastError;
}

async function shopifyGraphqlOnce(query, variables) {
  const { endpoint, token } = getShopifyConfig();

  const response = await fetch(endpoint, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-Shopify-Access-Token': token,
    },
    body: JSON.stringify({ query, variables }),
  });

  const payload = await response.json();

  if (!response.ok) {
    throw new Error(`Shopify HTTP ${response.status}: ${JSON.stringify(payload)}`);
  }

  if (payload.errors?.length) {
    throw new Error(`Shopify GraphQL error: ${JSON.stringify(payload.errors)}`);
  }

  return payload;
}

async function shopifyGraphql(query, variables) {
  const maxRetries = Number(process.env.SHOPIFY_MAX_RETRIES ?? DEFAULT_MAX_RETRIES);
  const baseDelayMs = Number(process.env.SHOPIFY_RETRY_BASE_MS ?? DEFAULT_RETRY_BASE_MS);

  return withRetry(() => shopifyGraphqlOnce(query, variables), {
    maxRetries,
    baseDelayMs,
    label: 'Shopify request',
  });
}

async function throttleIfNeeded(payload) {
  const throttle = payload.extensions?.cost?.throttleStatus;
  if (!throttle) {
    return;
  }

  if (throttle.currentlyAvailable < 100) {
    const waitMs = Math.ceil((100 - throttle.currentlyAvailable) / throttle.restoreRate) * 1000;
    await sleep(Math.min(waitMs, 2000));
  }
}

async function findShopifyOrdersBatch(orderIds) {
  const query = buildBatchSearchQuery(orderIds);
  const payload = await shopifyGraphql(SHOPIFY_ORDERS_BATCH_QUERY, {
    query,
    first: orderIds.length,
  });

  await throttleIfNeeded(payload);

  return payload.data?.orders?.edges?.map((edge) => edge.node) ?? [];
}

export async function checkOrdersInShopify(orders, options = {}) {
  const batchSize = Number(options.batchSize ?? process.env.SHOPIFY_BATCH_SIZE ?? DEFAULT_BATCH_SIZE);
  const checkpointEvery = Number(
    options.checkpointEvery ?? process.env.CHECKPOINT_EVERY_BATCHES ?? DEFAULT_CHECKPOINT_EVERY,
  );
  const batches = chunk(orders, batchSize);
  const missing = [];
  const errors = [];
  let batchesCompleted = 0;

  const onBatchComplete = options.onBatchComplete;

  console.log(
    `Checking ${orders.length} orders: ${batches.length} API call(s), ${batchSize} IDs/call.`,
  );

  for (let batchIndex = 0; batchIndex < batches.length; batchIndex++) {
    const batch = batches[batchIndex];
    const batchFoundIds = [];
    const batchMissingIds = [];
    const batchOrderIds = batch.map((order) => String(order.orderId));
    let batchSucceeded = false;

    try {
      const shopifyOrders = await findShopifyOrdersBatch(batch.map((order) => order.orderId));

      const foundOrderIds = new Set(
        shopifyOrders.map((shopifyOrder) => shopifyNameToOrderId(shopifyOrder.name)),
      );

      for (const order of batch) {
        const orderIdKey = normalizeOrderId(order.orderId);

        if (foundOrderIds.has(orderIdKey)) {
          batchFoundIds.push(String(order.orderId));
        } else {
          batchMissingIds.push(String(order.orderId));
          missing.push({ dbOrder: order });
        }
      }

      batchSucceeded = true;
    } catch (error) {
      for (const order of batch) {
        errors.push({ dbOrder: order, error: error.message });
      }
      console.error(`  Batch ${batchIndex + 1} failed: ${formatError(error)}`);
    }

    if (options.outputLog) {
      await options.outputLog.foundLog.append(batchFoundIds);
      await options.outputLog.missingLog.append(batchMissingIds);
    }

    if (batchSucceeded && onBatchComplete) {
      await onBatchComplete({
        processedOrderIds: batchOrderIds,
        foundCount: batchFoundIds.length,
        missingCount: batchMissingIds.length,
        batchesCompleted: ++batchesCompleted,
        checkpointEvery,
      });
    }

    if ((batchIndex + 1) % 10 === 0 || batchIndex === batches.length - 1) {
      console.log(`  Progress: ${batchIndex + 1}/${batches.length} batches`);
    }
  }

  return { foundCount: orders.length - missing.length - errors.length, missing, errors };
}

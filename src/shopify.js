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
const DEFAULT_CONCURRENCY = 4;
const DEFAULT_CHECKPOINT_EVERY = 5;

function getShopifyConfig() {
  const shop = process.env.SHOPIFY_SHOP;
  const token = process.env.SHOPIFY_ACCESS_TOKEN;
  const apiVersion = process.env.SHOPIFY_API_VERSION || '2024-01';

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

function buildShopifyOrderSearchQuery(orderId) {
  return `name:'${orderId}'`;
}

function buildBatchSearchQuery(orderIds) {
  return orderIds.map((orderId) => buildShopifyOrderSearchQuery(orderId)).join(' OR ');
}

function shopifyNameToOrderId(name) {
  return String(name);
}

async function shopifyGraphql(query, variables) {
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

async function runPool(items, concurrency, worker) {
  let nextIndex = 0;

  async function runner() {
    while (nextIndex < items.length) {
      const current = nextIndex;
      nextIndex += 1;
      await worker(items[current], current);
    }
  }

  await Promise.all(Array.from({ length: Math.min(concurrency, items.length) }, runner));
}

export async function checkOrdersInShopify(orders, options = {}) {
  const batchSize = Number(options.batchSize ?? process.env.SHOPIFY_BATCH_SIZE ?? DEFAULT_BATCH_SIZE);
  const concurrency = Number(options.concurrency ?? process.env.SHOPIFY_CONCURRENCY ?? DEFAULT_CONCURRENCY);
  const checkpointEvery = Number(
    options.checkpointEvery ?? process.env.CHECKPOINT_EVERY_BATCHES ?? DEFAULT_CHECKPOINT_EVERY,
  );
  const batches = chunk(orders, batchSize);
  const missing = [];
  const errors = [];
  let batchesCompleted = 0;

  const onBatchComplete = options.onBatchComplete;

  console.log(
    `Checking ${orders.length} orders: ${batches.length} API call(s), ${batchSize} IDs/call, concurrency ${concurrency}.`,
  );

  await runPool(batches, concurrency, async (batch, batchIndex) => {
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
        const orderIdKey = String(order.orderId);

        if (foundOrderIds.has(orderIdKey)) {
          // order exists in Shopify; no output needed
        } else {
          batchMissingIds.push(orderIdKey);
          missing.push({ dbOrder: order });
        }
      }

      batchSucceeded = true;
    } catch (error) {
      for (const order of batch) {
        errors.push({ dbOrder: order, error: error.message });
      }
      console.error(`  Batch ${batchIndex + 1} failed: ${error.message}`);
    }

    if (options.outputLog) {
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
  });

  return { foundCount: orders.length - missing.length - errors.length, missing, errors };
}

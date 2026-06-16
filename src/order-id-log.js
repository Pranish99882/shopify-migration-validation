import { appendFile, mkdir, writeFile } from 'node:fs/promises';
import { dirname } from 'node:path';

export function createOrderIdLog(filePath, { truncate = false } = {}) {
  let queue = Promise.resolve();

  return {
    init() {
      if (truncate) {
        queue = queue.then(() => writeFile(filePath, '', 'utf8'));
      }
      return queue;
    },

    append(orderIds) {
      if (!orderIds.length) {
        return queue;
      }

      const chunk = `${orderIds.map(String).join('\n')}\n`;
      queue = queue.then(() => appendFile(filePath, chunk, 'utf8'));
      return queue;
    },

    flush() {
      return queue;
    },
  };
}

export async function openOutputLogs({ missingPath, foundPath, truncate = false }) {
  await mkdir(dirname(missingPath), { recursive: true });

  const missingLog = createOrderIdLog(missingPath);
  const foundLog = createOrderIdLog(foundPath);

  if (truncate) {
    await missingLog.init();
    await foundLog.init();
  }

  return {
    missingPath,
    foundPath,
    missingLog,
    foundLog,
  };
}

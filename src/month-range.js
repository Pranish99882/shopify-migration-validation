import { join } from 'node:path';

export const RUN_DIR = join(process.cwd(), 'output', 'run');

function pad2(value) {
  return String(value).padStart(2, '0');
}

export function parseDateTime(value) {
  const [datePart, timePart = '00:00:00'] = value.trim().split(' ');
  const [year, month, day] = datePart.split('-').map(Number);
  const [hour, minute, second] = timePart.split(':').map(Number);

  return { year, month, day, hour, minute, second };
}

export function formatDateTime({ year, month, day, hour, minute, second }) {
  return `${year}-${pad2(month)}-${pad2(day)} ${pad2(hour)}:${pad2(minute)}:${pad2(second)}`;
}

export function getMonthKey(year, month) {
  return `${year}-${pad2(month)}`;
}

export function daysInMonth(year, month) {
  return new Date(year, month, 0).getDate();
}

export function splitIntoMonths(orderDateFrom, orderDateTo) {
  const from = parseDateTime(orderDateFrom);
  const to = parseDateTime(orderDateTo);
  const months = [];

  let year = from.year;
  let month = from.month;

  while (year < to.year || (year === to.year && month <= to.month)) {
    const isFirst = year === from.year && month === from.month;
    const isLast = year === to.year && month === to.month;

    const fromDateTime = isFirst
      ? orderDateFrom.trim()
      : formatDateTime({
        year,
        month,
        day: 1,
        hour: 0,
        minute: 0,
        second: 0,
      });

    const toDateTime = isLast
      ? orderDateTo.trim()
      : formatDateTime({
        year,
        month,
        day: daysInMonth(year, month),
        hour: 23,
        minute: 59,
        second: 59,
      });

    months.push({
      key: getMonthKey(year, month),
      from: fromDateTime,
      to: toDateTime,
    });

    month += 1;
    if (month > 12) {
      month = 1;
      year += 1;
    }
  }

  return months;
}

export function getMonthOutputPaths(monthKey, runDir = RUN_DIR) {
  return {
    foundPath: join(runDir, `${monthKey}-found.txt`),
    missingPath: join(runDir, `${monthKey}-missing.txt`),
  };
}

/**
 * Files of a DurableItemStore:
 *
 *   mutations.wal          the first log, before any compaction
 *   snapshot.jsonl         every table and item, plus the name of the log that continues it
 *   mutations-000002.wal   the log named by the snapshot
 *
 * The snapshot is the only pointer to the current log. It is written to a
 * temporary file and renamed into place, and that rename is the switch: before
 * it the old snapshot and old log count, after it the new pair does. Anything
 * else in the directory is a leftover of an interrupted compaction.
 */
import { createHash } from 'crypto';
import { createReadStream } from 'fs';
import { appendFile, open, readdir, rename, rm, truncate } from 'fs/promises';
import { join } from 'path';

const FIRST_LOG = 'mutations.wal';
const SNAPSHOT = 'snapshot.jsonl';
const SNAPSHOT_TMP = 'snapshot.jsonl.tmp';
/** A log, or a part of it that distributed-core's WAL writer rotated out (`.0001`). */
const LOG_FILE = /^(mutations(?:-\d{6,})?\.wal)(\.\d{4})?$/;

export function logAfter(log: string): string {
  const generation = Number(/-(\d+)\.wal$/.exec(log)?.[1] ?? 1);
  return `mutations-${String(generation + 1).padStart(6, '0')}.wal`;
}

/** Split a file into lines. `end` is the offset after the line and its newline. */
async function* readLines(path: string): AsyncGenerator<{ line: string; end: number; terminated: boolean }> {
  let rest: Buffer[] = [];
  let end = 0;
  for await (const chunk of createReadStream(path, { highWaterMark: 1024 * 1024 }) as AsyncIterable<Buffer>) {
    let from = 0;
    for (let at = chunk.indexOf(10); at >= 0; at = chunk.indexOf(10, from)) {
      const line = Buffer.concat([...rest, chunk.subarray(from, at)]);
      rest = [];
      from = at + 1;
      end += line.length + 1;
      yield { line: line.toString('utf8'), end, terminated: true };
    }
    if (from < chunk.length) rest.push(chunk.subarray(from));
  }
  const line = Buffer.concat(rest);
  if (line.length > 0) yield { line: line.toString('utf8'), end: end + line.length, terminated: false };
}

/** The mutation in a line of the log, or undefined if the line is damaged. */
function parseLogLine(line: string): unknown {
  try {
    const entry = JSON.parse(line) as { checksum?: string; data?: { metadata?: unknown } };
    const checksum = createHash('sha256').update(JSON.stringify(entry.data)).digest('hex');
    return entry.checksum === checksum ? entry.data?.metadata : undefined;
  } catch {
    return undefined;
  }
}

async function logFiles(dir: string): Promise<Array<{ file: string; log: string; part: string }>> {
  const found = [];
  for (const file of await readdir(dir)) {
    const match = LOG_FILE.exec(file);
    // The active part has no number and is the newest: '~' sorts after '.0001'.
    if (match) found.push({ file, log: match[1], part: match[2] ?? '~' });
  }
  return found.sort((a, b) => (a.part < b.part ? -1 : 1));
}

/**
 * Pass every mutation of `log` to `apply`, in order. A write that was cut off
 * at the end of the log was never acknowledged; it is removed, because the
 * next record would otherwise be appended to the same line and be lost too.
 */
export async function replayLog<T>(
  dir: string,
  log: string,
  apply: (mutation: T) => Promise<void>,
): Promise<{ records: number; bytes: number }> {
  let records = 0;
  let bytes = 0;
  for (const { file } of (await logFiles(dir)).filter(f => f.log === log)) {
    const path = join(dir, file);
    let intact = 0;
    let damaged = 0;
    let torn: 'no' | 'newline' | 'record' = 'no';
    for await (const { line, end, terminated } of readLines(path)) {
      if (!line.trim() && terminated) {
        intact = end;
        continue;
      }
      const mutation = parseLogLine(line);
      if (!terminated) torn = mutation === undefined ? 'record' : 'newline';
      else if (mutation === undefined) damaged++;
      if (mutation !== undefined) {
        await apply(mutation as T);
        records++;
      }
      if (torn !== 'record') intact = end;
    }
    if (torn === 'record') await truncate(path, intact);
    if (torn === 'newline') await appendFile(path, '\n');
    if (damaged > 0) console.warn(`[DurableItemStore] ${path}: skipped ${damaged} damaged record(s)`);
    bytes += intact;
  }
  return { records, bytes };
}

/** Remove what an interrupted compaction left behind. */
export async function removeLeftovers(dir: string, currentLog: string): Promise<void> {
  await rm(join(dir, SNAPSHOT_TMP), { force: true });
  for (const { file, log } of await logFiles(dir)) {
    if (log !== currentLog) await rm(join(dir, file), { force: true });
  }
}

/**
 * Write a snapshot and switch to it. When this rejects, the previous snapshot
 * and log are still the current ones.
 */
export async function writeSnapshot(
  dir: string,
  nextLog: string,
  records: AsyncIterable<unknown>,
): Promise<{ records: number; bytes: number }> {
  const tmp = join(dir, SNAPSHOT_TMP);
  const hash = createHash('sha256');
  let count = 0;
  let bytes = 0;
  let buffered = '';
  const file = await open(tmp, 'w');
  try {
    const add = async (record: unknown): Promise<void> => {
      buffered += JSON.stringify(record) + '\n';
      if (buffered.length > 1024 * 1024) await flush();
    };
    const flush = async (): Promise<void> => {
      const chunk = Buffer.from(buffered, 'utf8');
      buffered = '';
      hash.update(chunk);
      bytes += chunk.length;
      await file.appendFile(chunk);
    };
    await add({ format: 1, log: nextLog });
    for await (const record of records) {
      await add(record);
      count++;
    }
    await flush();
    await file.appendFile(JSON.stringify({ end: count, sha256: hash.digest('hex') }) + '\n');
    await file.sync();
  } finally {
    await file.close();
  }
  await rename(tmp, join(dir, SNAPSHOT));
  return { records: count, bytes };
}

/**
 * Pass every record of the snapshot to `apply` and return the log that
 * continues it. A snapshot is complete before it gets its name, so a damaged
 * one means the disk changed it: throw rather than start with missing data.
 */
export async function readSnapshot<T>(
  dir: string,
  apply: (record: T) => Promise<void>,
): Promise<{ log: string; records: number; bytes: number }> {
  if (!(await readdir(dir)).includes(SNAPSHOT)) return { log: FIRST_LOG, records: 0, bytes: 0 };
  const path = join(dir, SNAPSHOT);
  const damaged = (why: string): Error => new Error(`${path} is damaged (${why}); restore it from a backup`);
  const hash = createHash('sha256');
  let log: string | undefined;
  let records = 0;
  let bytes = 0;
  let complete = false;
  for await (const { line, end } of readLines(path)) {
    let record: { format?: number; log?: string; end?: number; sha256?: string };
    try {
      record = JSON.parse(line);
    } catch {
      throw damaged('unreadable line');
    }
    if (log === undefined) {
      if (record.format !== 1 || !record.log) throw damaged('unknown format');
      log = record.log;
    } else if (record.end !== undefined) {
      if (record.end !== records || record.sha256 !== hash.digest('hex')) throw damaged('wrong checksum');
      complete = true;
      break;
    } else {
      await apply(record as T);
      records++;
    }
    hash.update(line + '\n');
    bytes = end;
  }
  if (!log || !complete) throw damaged('incomplete');
  return { log, records, bytes };
}

/**
 * fsync a directory so that file creations and renames in it survive an OS
 * crash. Some filesystems refuse; returns whether it worked.
 */
export async function syncDir(dir: string): Promise<boolean> {
  const handle = await open(dir, 'r').catch(() => null);
  if (!handle) return false;
  try {
    await handle.sync();
    return true;
  } catch {
    return false;
  } finally {
    await handle.close().catch(() => undefined);
  }
}

/**
 * readAuditTail — reads the last N lines of a JSONL audit log file, optionally
 * filtering to events at or after a given timestamp.
 *
 * Uses a reverse-scan approach: reads from the end of the file in chunks so
 * large log files don't have to be fully loaded into memory. For files smaller
 * than the chunk size the whole file is read in one pass.
 */

import * as fs from 'fs';
import type { AuditEvent } from './AuditLog';

const DEFAULT_CHUNK_SIZE = 64 * 1024; // 64 KB per chunk — plenty for 1000s of events

export interface AuditTailOptions {
  /** Maximum number of events to return (default 100, capped at 10000). */
  lines?: number;
  /** Only return events with t >= since (Unix epoch ms). */
  since?: number;
}

/**
 * Read the tail of a JSONL audit log, return parsed events.
 *
 * @throws Error if the file cannot be opened (e.g. EACCES).
 *         Returns [] when the file doesn't exist yet (ENOENT) — normal for
 *         a freshly started server that hasn't emitted an event yet.
 */
export function readAuditTail(filePath: string, opts: AuditTailOptions = {}): AuditEvent[] {
  const maxLines = Math.min(10000, Math.max(1, opts.lines ?? 100));
  const since = opts.since;

  let fd: number;
  let size: number;
  try {
    fd = fs.openSync(filePath, 'r');
    size = fs.fstatSync(fd).size;
  } catch (err: any) {
    if (err?.code === 'ENOENT') return [];
    throw err;
  }

  try {
    // Collect raw lines in reverse order, stopping once we have enough.
    const reversedLines: string[] = [];
    let remaining = size;
    let leftover = '';

    while (remaining > 0 && reversedLines.length < maxLines) {
      const chunkSize = Math.min(DEFAULT_CHUNK_SIZE, remaining);
      const offset = remaining - chunkSize;
      const buf = Buffer.alloc(chunkSize);
      const bytesRead = fs.readSync(fd, buf, 0, chunkSize, offset);
      remaining -= bytesRead;

      // Prepend the leftover from the previous iteration so split boundaries
      // are handled correctly.
      const chunk = buf.slice(0, bytesRead).toString('utf8') + leftover;
      const parts = chunk.split('\n');

      // The first element may be a partial line (we started mid-file);
      // save it as leftover for the next chunk.
      leftover = parts[0] ?? '';

      // Walk backwards through complete lines.
      for (let i = parts.length - 1; i >= 1; i--) {
        const line = parts[i].trim();
        if (!line) continue;
        reversedLines.push(line);
        if (reversedLines.length >= maxLines) break;
      }
    }

    // Handle any leftover from the very beginning of the file.
    if (leftover.trim() && reversedLines.length < maxLines) {
      reversedLines.push(leftover.trim());
    }

    // reversedLines is newest-first; reverse to restore chronological order.
    const lines = reversedLines.reverse();

    const events: AuditEvent[] = [];
    for (const line of lines) {
      let evt: AuditEvent;
      try {
        evt = JSON.parse(line) as AuditEvent;
      } catch {
        continue; // skip malformed lines
      }
      if (since !== undefined && evt.t < since) continue;
      events.push(evt);
    }

    return events;
  } finally {
    try { fs.closeSync(fd); } catch { /* ignore */ }
  }
}

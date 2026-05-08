import { readFile } from 'fs/promises';

/**
 * Represents a single captured DynamoDB request with optional expected response.
 */
export interface CapturedRequest {
  timestamp: number;
  operation: string;
  request: Record<string, unknown>;
  expectedResponse?: { status: number; body: unknown };
}

/**
 * A capture file: metadata header followed by an array of requests.
 */
export interface CaptureFile {
  metadata: { capturedAt: string; source: string; operationCount: number };
  requests: CapturedRequest[];
}

/**
 * Parse a JSONL capture file.
 * First line is metadata JSON, subsequent lines are CapturedRequest JSON objects.
 */
export async function parseCaptureFile(filePath: string): Promise<CaptureFile> {
  const content = await readFile(filePath, 'utf-8');
  const lines = content.trim().split('\n').filter((l) => l.trim().length > 0);

  if (lines.length === 0) {
    throw new Error('Capture file is empty');
  }

  const metadata = JSON.parse(lines[0]);
  const requests: CapturedRequest[] = [];

  for (let i = 1; i < lines.length; i++) {
    requests.push(JSON.parse(lines[i]));
  }

  return { metadata, requests };
}

/**
 * Validate a parsed capture file, returning an array of error strings.
 * An empty array means the file is valid.
 */
export function validateCapture(capture: CaptureFile): string[] {
  const errors: string[] = [];

  if (!capture.metadata) {
    errors.push('Missing metadata');
  } else {
    if (!capture.metadata.capturedAt) {
      errors.push('metadata.capturedAt is required');
    }
    if (!capture.metadata.source) {
      errors.push('metadata.source is required');
    }
    if (typeof capture.metadata.operationCount !== 'number') {
      errors.push('metadata.operationCount must be a number');
    }
    if (
      capture.metadata.operationCount !== undefined &&
      capture.metadata.operationCount !== capture.requests.length
    ) {
      errors.push(
        `metadata.operationCount (${capture.metadata.operationCount}) does not match actual request count (${capture.requests.length})`,
      );
    }
  }

  for (let i = 0; i < capture.requests.length; i++) {
    const req = capture.requests[i];
    if (typeof req.timestamp !== 'number') {
      errors.push(`requests[${i}]: timestamp must be a number`);
    }
    if (!req.operation || typeof req.operation !== 'string') {
      errors.push(`requests[${i}]: operation is required and must be a string`);
    }
    if (!req.request || typeof req.request !== 'object') {
      errors.push(`requests[${i}]: request is required and must be an object`);
    }
    if (req.expectedResponse !== undefined) {
      if (typeof req.expectedResponse.status !== 'number') {
        errors.push(`requests[${i}]: expectedResponse.status must be a number`);
      }
      if (req.expectedResponse.body === undefined) {
        errors.push(`requests[${i}]: expectedResponse.body is required when expectedResponse is present`);
      }
    }
  }

  return errors;
}

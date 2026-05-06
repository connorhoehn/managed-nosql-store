import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DivergenceReporter } from './DivergenceReporter';

/**
 * ShadowWriter intercepts DynamoDB SDK calls and replays them against both
 * a primary (managed-nosql-store) and shadow (dynamodb-local) endpoint.
 *
 * - The primary response is always returned to the caller.
 * - The shadow replay runs concurrently and never blocks the primary.
 * - Responses are compared and divergences are logged.
 */
export class ShadowWriter {
  private inflightShadowOps: Promise<void>[] = [];

  constructor(
    private primary: DynamoDBClient,
    private shadow: DynamoDBClient,
    private reporter: DivergenceReporter,
  ) {}

  /**
   * Send a command to both primary and shadow endpoints.
   * Returns the primary result. Shadow comparison happens asynchronously.
   */
  async send(command: { constructor: { name: string }; input?: unknown }): Promise<any> {
    const opName = command.constructor.name;
    const primaryStart = Date.now();

    let primaryResult: any;
    let primaryError: any;

    try {
      primaryResult = await this.primary.send(command as any);
    } catch (err: any) {
      primaryError = err;
    }

    const primaryMs = Date.now() - primaryStart;

    // Replay on shadow concurrently — never block primary path
    const shadowPromise = this.replayOnShadow(opName, command, primaryResult, primaryError, primaryMs);
    this.inflightShadowOps.push(shadowPromise);

    // Clean up resolved promises periodically
    if (this.inflightShadowOps.length > 100) {
      this.inflightShadowOps = this.inflightShadowOps.filter(
        (p) => {
          let resolved = false;
          p.then(() => { resolved = true; }).catch(() => { resolved = true; });
          return !resolved;
        }
      );
    }

    if (primaryError) {
      throw primaryError;
    }

    return primaryResult;
  }

  /**
   * Wait for all inflight shadow operations to complete.
   * Call this before generating reports to ensure all comparisons are done.
   */
  async drain(): Promise<void> {
    await Promise.allSettled(this.inflightShadowOps);
    this.inflightShadowOps = [];
  }

  private async replayOnShadow(
    opName: string,
    command: any,
    primaryResult: any,
    primaryError: any,
    primaryMs: number,
  ): Promise<void> {
    const shadowStart = Date.now();

    try {
      const shadowResult = await this.shadow.send(command);
      const shadowMs = Date.now() - shadowStart;

      if (primaryError) {
        // Primary errored but shadow succeeded — divergence
        this.reporter.compare(
          opName,
          { error: primaryError.name || 'Error', message: primaryError.message },
          shadowResult,
          primaryMs,
          shadowMs,
        );
      } else {
        this.reporter.compare(opName, primaryResult, shadowResult, primaryMs, shadowMs);
      }
    } catch (shadowErr: any) {
      const shadowMs = Date.now() - shadowStart;

      if (primaryError) {
        // Both errored — compare error types
        this.reporter.compareErrors(opName, primaryError, shadowErr, primaryMs, shadowMs);
      } else {
        // Shadow errored but primary succeeded — divergence
        this.reporter.shadowError(opName, shadowErr);
      }
    }
  }
}

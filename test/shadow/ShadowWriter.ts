import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DivergenceReporter } from './DivergenceReporter';

/**
 * ShadowWriter intercepts DynamoDB SDK calls and replays them against both
 * a primary (managed-nosql-store) and shadow (dynamodb-local) endpoint.
 *
 * - The primary response is always returned to the caller.
 * - Shadow replays run off the primary path (never block it) but are
 *   serialized in dispatch order: each replay awaits the previous one.
 *   Without this serialization, two ops touching the same key (Put then
 *   Update, Put then Query, two Puts to the same conditional key) could
 *   land on the shadow in arbitrary order, producing spurious divergences
 *   that look like managed-nosql-store bugs but are actually harness
 *   artifacts. See test/shadow-harness-race.test.ts for reproduction.
 * - Responses are compared and divergences are logged.
 */
export class ShadowWriter {
  /**
   * Tail of the serialized shadow-replay chain. Each new replay attaches
   * itself to this tail so that shadow ops execute in the same order they
   * were dispatched on the primary, while still running off the caller's
   * critical path.
   */
  private shadowTail: Promise<void> = Promise.resolve();

  constructor(
    private primary: DynamoDBClient,
    private shadow: DynamoDBClient,
    private reporter: DivergenceReporter,
  ) {}

  /**
   * Send a command to both primary and shadow endpoints.
   * Returns the primary result. Shadow comparison happens asynchronously
   * but is serialized in dispatch order against earlier shadow replays.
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

    // Chain the next shadow replay onto the tail so ops execute on the
    // shadow in dispatch order (not in completion order). Any rejection
    // from earlier replays must not poison later ones, so we attach via
    // .then(...).catch(() => {}) — every link resolves successfully.
    const prev = this.shadowTail;
    this.shadowTail = prev.then(
      () => this.replayOnShadow(opName, command, primaryResult, primaryError, primaryMs),
      () => this.replayOnShadow(opName, command, primaryResult, primaryError, primaryMs),
    );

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
    // Awaiting the tail drains every replay queued so far, in order.
    await this.shadowTail.catch(() => {});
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

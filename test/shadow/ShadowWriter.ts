import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DivergenceReporter } from './DivergenceReporter';

export class ShadowWriter {
  constructor(
    private primary: DynamoDBClient,
    private shadow: DynamoDBClient,
    private reporter: DivergenceReporter
  ) {}

  async send<TInput extends object, TOutput extends object>(
    command: { constructor: { name: string } },
    cmdInput: TInput
  ): Promise<TOutput> {
    const opName = command.constructor.name;
    const primaryStart = Date.now();

    try {
      // Execute against primary (managed-nosql-store)
      const primaryResult = await this.primary.send(command as any);
      const primaryMs = Date.now() - primaryStart;

      // Replay on shadow asynchronously (don't block)
      this.replayOnShadow(opName, command, primaryResult, primaryMs).catch(() => {
        // Silent failure — shadow should never break primary
      });

      return primaryResult as TOutput;
    } catch (primaryErr) {
      // Even on primary error, try to replay on shadow for comparison
      this.replayOnShadow(opName, command, { error: primaryErr }, 0).catch(() => {});
      throw primaryErr;
    }
  }

  private async replayOnShadow(
    opName: string,
    command: any,
    primaryResult: any,
    primaryMs: number
  ): Promise<void> {
    const shadowStart = Date.now();
    try {
      const shadowResult = await this.shadow.send(command);
      const shadowMs = Date.now() - shadowStart;
      this.reporter.compare(opName, primaryResult, shadowResult, primaryMs, shadowMs);
    } catch (shadowErr) {
      this.reporter.shadowError(opName, shadowErr);
    }
  }
}

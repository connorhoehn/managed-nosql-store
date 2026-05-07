import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import http from 'http';
import { HttpServer } from '../src/server/HttpServer';

let server: HttpServer;
let baseUrl: string;

function ddbPost(target: string, body: object): Promise<{ status: number; data: any }> {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(body);
    const url = new URL(baseUrl);
    const options: http.RequestOptions = {
      hostname: url.hostname,
      port: parseInt(url.port),
      path: '/',
      method: 'POST',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': `DynamoDB_20120810.${target}`,
        'Content-Length': Buffer.byteLength(payload),
      },
    };
    const req = http.request(options, res => {
      let raw = '';
      res.on('data', d => { raw += d; });
      res.on('end', () => resolve({ status: res.statusCode ?? 0, data: JSON.parse(raw) }));
    });
    req.on('error', reject);
    req.write(payload);
    req.end();
  });
}

beforeAll(async () => {
  server = new HttpServer(undefined, { port: 0 });
  await server.start();
  const addr = (server as any).server.address();
  baseUrl = `http://127.0.0.1:${addr.port}`;
});

afterAll(async () => { await server.stop(); });

describe('Stub API handlers', () => {
  it('DescribeContributorInsights returns disabled status with table name', async () => {
    const res = await ddbPost('DescribeContributorInsights', { TableName: 'my-table' });
    expect(res.status).toBe(200);
    expect(res.data.ContributorInsightsRuleList).toEqual([]);
    expect(res.data.ContributorInsightsStatus).toBe('DISABLED');
    expect(res.data.TableName).toBe('my-table');
  });

  it('UpdateContributorInsights returns ENABLING when action is ENABLE', async () => {
    const res = await ddbPost('UpdateContributorInsights', {
      TableName: 'my-table',
      ContributorInsightsAction: 'ENABLE',
    });
    expect(res.status).toBe(200);
    expect(res.data.TableName).toBe('my-table');
    expect(res.data.ContributorInsightsStatus).toBe('ENABLING');
  });

  it('UpdateContributorInsights returns DISABLING when action is DISABLE', async () => {
    const res = await ddbPost('UpdateContributorInsights', {
      TableName: 'my-table',
      ContributorInsightsAction: 'DISABLE',
    });
    expect(res.status).toBe(200);
    expect(res.data.TableName).toBe('my-table');
    expect(res.data.ContributorInsightsStatus).toBe('DISABLING');
  });

  it('ListContributorInsights returns empty summaries', async () => {
    const res = await ddbPost('ListContributorInsights', {});
    expect(res.status).toBe(200);
    expect(res.data.ContributorInsightsSummaries).toEqual([]);
  });

  it('DescribeKinesisStreamingDestination returns table name with empty destinations', async () => {
    const res = await ddbPost('DescribeKinesisStreamingDestination', { TableName: 'my-table' });
    expect(res.status).toBe(200);
    expect(res.data.TableName).toBe('my-table');
    expect(res.data.KinesisDataStreamDestinations).toEqual([]);
  });

  it('EnableKinesisStreamingDestination returns ENABLING status', async () => {
    const res = await ddbPost('EnableKinesisStreamingDestination', {
      TableName: 'my-table',
      StreamArn: 'arn:aws:kinesis:us-east-1:123456789:stream/my-stream',
    });
    expect(res.status).toBe(200);
    expect(res.data.TableName).toBe('my-table');
    expect(res.data.StreamArn).toBe('arn:aws:kinesis:us-east-1:123456789:stream/my-stream');
    expect(res.data.DestinationStatus).toBe('ENABLING');
  });

  it('DisableKinesisStreamingDestination returns DISABLING status', async () => {
    const res = await ddbPost('DisableKinesisStreamingDestination', {
      TableName: 'my-table',
      StreamArn: 'arn:aws:kinesis:us-east-1:123456789:stream/my-stream',
    });
    expect(res.status).toBe(200);
    expect(res.data.TableName).toBe('my-table');
    expect(res.data.StreamArn).toBe('arn:aws:kinesis:us-east-1:123456789:stream/my-stream');
    expect(res.data.DestinationStatus).toBe('DISABLING');
  });

  it('DescribeExport returns FAILED export description', async () => {
    const res = await ddbPost('DescribeExport', { ExportArn: 'arn:aws:dynamodb:us-east-1:123:table/t/export/123' });
    expect(res.status).toBe(200);
    expect(res.data.ExportDescription.ExportStatus).toBe('FAILED');
    expect(res.data.ExportDescription.FailureMessage).toBe('Export not supported');
  });

  it('ListExports returns empty summaries', async () => {
    const res = await ddbPost('ListExports', {});
    expect(res.status).toBe(200);
    expect(res.data.ExportSummaries).toEqual([]);
  });

  it('ListImports returns empty list', async () => {
    const res = await ddbPost('ListImports', {});
    expect(res.status).toBe(200);
    expect(res.data.ImportSummaryList).toEqual([]);
  });

  it('DescribeImport returns FAILED import description', async () => {
    const res = await ddbPost('DescribeImport', { ImportArn: 'arn:aws:dynamodb:us-east-1:123:table/t/import/123' });
    expect(res.status).toBe(200);
    expect(res.data.ImportTableDescription.ImportStatus).toBe('FAILED');
    expect(res.data.ImportTableDescription.FailureMessage).toBe('Import not supported');
  });
});

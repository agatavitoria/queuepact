import {
  ChangeMessageVisibilityCommand,
  DeleteMessageCommand,
  GetQueueAttributesCommand,
  GetQueueUrlCommand,
  SendMessageBatchCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
  type Message,
  type SQSClient,
} from '@aws-sdk/client-sqs';
import { randomUUID } from 'node:crypto';

interface FakeMessage {
  id: string;
  body: string;
  receiveCount: number;
  visibleAt: number;
  receiptHandle?: string;
  attributes?: Message['MessageAttributes'];
  groupId?: string;
}

/**
 * Simple in-memory SQS simulation for the transport unit tests.
 * Implements only what SqsTransport uses, with a real visibility timeout (in real ms).
 */
export class FakeSqsClient {
  readonly queues = new Map<string, FakeMessage[]>();
  readonly sent: SendMessageCommand['input'][] = [];
  readonly batches: SendMessageBatchCommand['input'][] = [];
  readonly visibilityChanges: number[] = [];
  /** Batch entry ids that should fail (simulates a partial failure). */
  failBatchIds = new Set<string>();
  private readonly visibilityTimeoutMs: number;

  constructor(queueNames: string[], options: { visibilityTimeoutMs?: number } = {}) {
    for (const name of queueNames) this.queues.set(this.url(name), []);
    this.visibilityTimeoutMs = options.visibilityTimeoutMs ?? 30_000;
  }

  url(name: string): string {
    return `http://fake-sqs/000000000000/${name}`;
  }

  messages(name: string): FakeMessage[] {
    return this.queues.get(this.url(name)) ?? [];
  }

  asClient(): SQSClient {
    return this as unknown as SQSClient;
  }

  destroy(): void {}

  async send(command: unknown, options?: { abortSignal?: AbortSignal }): Promise<unknown> {
    if (command instanceof GetQueueUrlCommand) {
      const url = this.url(command.input.QueueName!);
      if (!this.queues.has(url)) {
        const error = new Error('The specified queue does not exist.');
        error.name = 'QueueDoesNotExist';
        throw error;
      }
      return { QueueUrl: url };
    }

    if (command instanceof GetQueueAttributesCommand) {
      this.queue(command.input.QueueUrl!);
      return { Attributes: { VisibilityTimeout: String(this.visibilityTimeoutMs / 1000) } };
    }

    if (command instanceof SendMessageBatchCommand) {
      this.batches.push(command.input);
      const queue = this.queue(command.input.QueueUrl!);
      const Successful: Array<{ Id: string; MessageId: string }> = [];
      const Failed: Array<{ Id: string; Code: string; Message: string; SenderFault: boolean }> = [];
      for (const entry of command.input.Entries ?? []) {
        if (this.failBatchIds.has(entry.Id!)) {
          Failed.push({ Id: entry.Id!, Code: 'InternalError', Message: 'simulated failure', SenderFault: false });
          continue;
        }
        queue.push({
          id: randomUUID(),
          body: entry.MessageBody!,
          receiveCount: 0,
          visibleAt: Date.now() + (entry.DelaySeconds ?? 0) * 1000,
          attributes: entry.MessageAttributes,
          groupId: entry.MessageGroupId,
        });
        Successful.push({ Id: entry.Id!, MessageId: randomUUID() });
      }
      return { Successful, Failed };
    }

    if (command instanceof SendMessageCommand) {
      this.sent.push(command.input);
      const queue = this.queue(command.input.QueueUrl!);
      queue.push({
        id: randomUUID(),
        body: command.input.MessageBody!,
        receiveCount: 0,
        visibleAt: Date.now() + (command.input.DelaySeconds ?? 0) * 1000,
        attributes: command.input.MessageAttributes,
        groupId: command.input.MessageGroupId,
      });
      return { MessageId: randomUUID() };
    }

    if (command instanceof ReceiveMessageCommand) {
      const queue = this.queue(command.input.QueueUrl!);
      const deadline = Date.now() + (command.input.WaitTimeSeconds ?? 0) * 1000;
      // Simplified long polling
      while (true) {
        if (options?.abortSignal?.aborted) {
          const error = new Error('Request aborted');
          error.name = 'AbortError';
          throw error;
        }
        const now = Date.now();
        const visible = queue.filter((m) => m.visibleAt <= now).slice(0, command.input.MaxNumberOfMessages ?? 1);
        if (visible.length > 0 || now >= deadline) {
          const timeoutMs =
            command.input.VisibilityTimeout !== undefined
              ? command.input.VisibilityTimeout * 1000
              : this.visibilityTimeoutMs;
          return {
            Messages: visible.map((m) => {
              m.receiveCount += 1;
              m.visibleAt = now + timeoutMs;
              m.receiptHandle = randomUUID();
              return {
                MessageId: m.id,
                ReceiptHandle: m.receiptHandle,
                Body: m.body,
                Attributes: {
                  ApproximateReceiveCount: String(m.receiveCount),
                  ...(m.groupId ? { MessageGroupId: m.groupId } : {}),
                },
                MessageAttributes: m.attributes,
              } satisfies Message;
            }),
          };
        }
        await new Promise((r) => setTimeout(r, 5));
      }
    }

    if (command instanceof DeleteMessageCommand) {
      const queue = this.queue(command.input.QueueUrl!);
      const index = queue.findIndex((m) => m.receiptHandle === command.input.ReceiptHandle);
      if (index >= 0) queue.splice(index, 1);
      return {};
    }

    if (command instanceof ChangeMessageVisibilityCommand) {
      const queue = this.queue(command.input.QueueUrl!);
      const message = queue.find((m) => m.receiptHandle === command.input.ReceiptHandle);
      this.visibilityChanges.push(command.input.VisibilityTimeout ?? 0);
      if (message) message.visibleAt = Date.now() + (command.input.VisibilityTimeout ?? 0) * 1000;
      return {};
    }

    throw new Error(`Command not supported by FakeSqsClient: ${(command as object).constructor.name}`);
  }

  private queue(url: string): FakeMessage[] {
    const queue = this.queues.get(url);
    if (!queue) throw new Error(`Queue does not exist: ${url}`);
    return queue;
  }
}

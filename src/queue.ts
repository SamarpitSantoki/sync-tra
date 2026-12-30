import {
  ChangeMessageVisibilityCommand,
  CreateQueueCommand,
  DeleteMessageCommand,
  GetQueueAttributesCommand,
  GetQueueUrlCommand,
  ReceiveMessageCommand,
  SendMessageBatchCommand,
  SQSClient,
} from "@aws-sdk/client-sqs";
import type { ChangeEvent } from "./events.js";

export interface QueueMessage {
  id: string;
  body: string;
  receipt: string;
  /** How many times this message has been delivered, including now. */
  deliveries: number;
}

/** After this many failed deliveries SQS moves the event to the dead-letter queue. */
const MAX_DELIVERIES = 10;
const FOURTEEN_DAYS = String(14 * 24 * 3600);

export const deadLetterName = (name: string) => `${name}-dlq`;

/** One SQS queue. Uses AWS_ENDPOINT_URL when set, which is how LocalStack is reached. */
export class Queue {
  private constructor(private readonly sqs: SQSClient, private readonly url: string, readonly name: string) {}

  static async open(sqs: SQSClient, name: string): Promise<Queue> {
    const { QueueUrl } = await sqs.send(new GetQueueUrlCommand({ QueueName: name }));
    return new Queue(sqs, QueueUrl!, name);
  }

  /** Fails when the queue cannot be reached. */
  async ping(): Promise<void> {
    await this.sqs.send(new GetQueueAttributesCommand({ QueueUrl: this.url, AttributeNames: ["QueueArn"] }));
  }

  /** Resolves only when every event is safely on the queue. Without a delay, the queue's own setting applies. */
  async send(events: ChangeEvent[], delaySeconds?: number): Promise<void> {
    for (let i = 0; i < events.length; i += 10) {
      const { Failed } = await this.sqs.send(new SendMessageBatchCommand({
        QueueUrl: this.url,
        Entries: events.slice(i, i + 10).map((event, n) => ({ Id: String(n), MessageBody: JSON.stringify(event), DelaySeconds: delaySeconds })),
      }));
      if (Failed?.length) throw new Error(`Could not queue ${Failed.length} events: ${Failed[0]!.Message}`);
    }
  }

  async receive(waitSeconds: number): Promise<QueueMessage[]> {
    const { Messages = [] } = await this.sqs.send(new ReceiveMessageCommand({
      QueueUrl: this.url,
      MaxNumberOfMessages: 10,
      WaitTimeSeconds: waitSeconds,
      VisibilityTimeout: 60,
      MessageSystemAttributeNames: ["ApproximateReceiveCount"],
    }));
    return Messages.map((m) => ({
      id: m.MessageId!,
      body: m.Body!,
      receipt: m.ReceiptHandle!,
      deliveries: Number(m.Attributes?.ApproximateReceiveCount ?? 1),
    }));
  }

  async remove(message: QueueMessage): Promise<void> {
    await this.sqs.send(new DeleteMessageCommand({ QueueUrl: this.url, ReceiptHandle: message.receipt }));
  }

  /** Hides the message for a while before it is delivered again. */
  async retryIn(message: QueueMessage, seconds: number): Promise<void> {
    await this.sqs.send(new ChangeMessageVisibilityCommand({
      QueueUrl: this.url, ReceiptHandle: message.receipt, VisibilityTimeout: seconds,
    }));
  }
}

/** Creates a queue and its dead-letter queue. For local use; real ones belong in Terraform or similar. */
export async function createQueueWithDeadLetters(sqs: SQSClient, name: string): Promise<void> {
  const create = (QueueName: string, extra = {}) =>
    sqs.send(new CreateQueueCommand({ QueueName, Attributes: { MessageRetentionPeriod: FOURTEEN_DAYS, ...extra } }));
  const { QueueUrl } = await create(deadLetterName(name));
  const { Attributes } = await sqs.send(new GetQueueAttributesCommand({ QueueUrl, AttributeNames: ["QueueArn"] }));
  await create(name, {
    RedrivePolicy: JSON.stringify({ deadLetterTargetArn: Attributes!.QueueArn, maxReceiveCount: MAX_DELIVERIES }),
  });
}

export function parseQueuedEvent(body: string): ChangeEvent {
  const event = JSON.parse(body) as ChangeEvent;
  return { ...event, occurredAt: new Date(event.occurredAt) };
}

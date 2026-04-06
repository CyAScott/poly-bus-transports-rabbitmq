import {
  Headers,
  IncomingMessage,
  type IPolyBus,
  type ITransport,
  MessageInfo,
  MessageType,
  type Transaction
} from 'poly-bus';
import amqp, { type Channel, type ChannelModel, type ConsumeMessage, type Message } from 'amqplib';
import type { Options } from 'amqplib';
import type { RabbitMqConfig } from './rabbitmq-config';

interface PendingPublish {
  exchange: string;
  routingKey: string;
  body: Buffer;
  options: Options.Publish;
}

export class RabbitMqTransport implements ITransport {
  static readonly MAX_NUMBER_OF_BITS_TO_USE = 28;
  static readonly DELAY_QUEUE_COUNT = RabbitMqTransport.MAX_NUMBER_OF_BITS_TO_USE - 1;

  channel: Channel | null = null;
  connection: ChannelModel | null = null;
  readonly deadLetterEndpoint: string;
  readonly queueName: string;
  readonly supportsCommandMessages = true;
  readonly supportsDelayedCommands = true;
  readonly supportsSubscriptions = true;

  constructor(
    readonly config: RabbitMqConfig,
    private readonly bus: IPolyBus
  ) {
    this.deadLetterEndpoint = config.deadLetterQueueName ?? `${bus.name}.dead.letters`;
    this.queueName = config.queueName ?? bus.name;
  }

  async handleMessage(message: ConsumeMessage | null): Promise<void> {
    if (!message || !this.channel) {
      return;
    }

    try {
      const headers = this.readHeaders(message.properties.headers);
      const header = headers.get(Headers.MessageType) ?? '';
      const messageInfo = MessageInfo.getAttributeFromHeader(header);

      if (!messageInfo) {
        throw new Error(`Missing or invalid message header for message on queue: ${this.queueName}`);
      }

      const incomingMessage = new IncomingMessage(this.bus, message.content.toString('utf8'), messageInfo);
      incomingMessage.headers = headers;

      const transaction = await this.bus.createIncomingTransaction(incomingMessage);
      await transaction.commit();
      this.channel.ack(message);
    } catch (error) {
      this.config.log.error((error as Error).message, error);
    }
  }

  async handle(transaction: Transaction): Promise<void> {
    const channel = this.channel;
    if (!channel) {
      this.config.log.error(`Cannot send message from: ${this.queueName}`);
      return;
    }

    const messages: PendingPublish[] = [];

    for (const outgoingMessage of transaction.outgoingMessages) {
      try {
        const header = this.bus.messages.getHeaderByMessageInfo(outgoingMessage.messageInfo);
        if (header) {
          outgoingMessage.headers.set(Headers.MessageType, header);
        }
      } catch {
        // Ignore missing header registration to mirror .NET null-check semantics.
      }

      let exchange = this.config.directExchangeName;
      if (!outgoingMessage.endpoint) {
        exchange = outgoingMessage.messageInfo.type === MessageType.Command
          ? this.config.commandExchangeName
          : this.config.eventExchangeName;
      }

      let routingKey = outgoingMessage.endpoint ?? this.getRoutingKey(false, outgoingMessage.messageInfo);
      const deliverAt = outgoingMessage.deliverAt;

      if (deliverAt) {
        const delayInSeconds = Math.floor((deliverAt.getTime() - Date.now()) / 1000);
        if (delayInSeconds > 0) {
          let startingDelayQueue = 0;
          const parts: string[] = [];

          for (let n = RabbitMqTransport.DELAY_QUEUE_COUNT; n >= 0; n -= 1) {
            const enabled = ((delayInSeconds >> n) & 1) === 1;
            if (startingDelayQueue === 0 && enabled) {
              startingDelayQueue = n;
            }

            parts.push(enabled ? '1' : '0');
          }

          parts.push(outgoingMessage.endpoint ?? outgoingMessage.messageInfo.endpoint);
          routingKey = parts.join('.');
          exchange = this.delayQueueName(startingDelayQueue);
        }
      }

      messages.push({
        exchange,
        routingKey,
        body: Buffer.from(outgoingMessage.body, 'utf8'),
        options: {
          headers: Object.fromEntries(outgoingMessage.headers)
        }
      });
    }

    for (const message of messages) {
      this.config.log.info(`Publishing to ${message.exchange} using routing key ${message.routingKey}`);
      channel.publish(message.exchange, message.routingKey, message.body, message.options);
    }
  }

  async start(): Promise<void> {
    if (this.channel) {
      this.config.log.error(`RabbitMQ channel is already started for: ${this.queueName}`);
      return;
    }

    this.config.log.info(`Starting RabbitMQ channel for: ${this.queueName}`);

    const connectOptions: Options.Connect = {};
    this.connection = await amqp.connect(this.config.connectionString, connectOptions);
    this.channel = await this.connection.createChannel();

    const channel = this.channel;

    await channel.assertQueue(this.queueName, {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: this.config.queueArguments
    });

    await channel.assertExchange(this.config.commandExchangeName, 'topic', { durable: true });
    await channel.bindQueue(this.queueName, this.config.commandExchangeName, `${this.messageTypeSegment(MessageType.Command)}.${this.queueName}.#`);

    await channel.assertExchange(this.config.directExchangeName, 'topic', { durable: true });
    await channel.bindQueue(this.queueName, this.config.directExchangeName, this.queueName);

    await channel.assertExchange(this.config.eventExchangeName, 'topic', { durable: true });

    await channel.assertQueue(this.deadLetterEndpoint, {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: this.config.queueArguments
    });
    await channel.bindQueue(this.deadLetterEndpoint, this.config.directExchangeName, this.deadLetterEndpoint);

    await this.setupDelayQueues();

    await channel.consume(this.queueName, async (message) => {
      await this.handleMessage(message);
    }, { noAck: false });
  }

  async stop(): Promise<void> {
    if (this.channel) {
      try {
        await this.channel.close();
      } catch {
        // Ignore shutdown errors.
      }
      this.channel = null;
    }

    if (this.connection) {
      try {
        await this.connection.close();
      } catch {
        // Ignore shutdown errors.
      }
      this.connection = null;
    }
  }

  async subscribe(messageInfo: MessageInfo): Promise<void> {
    const channel = this.channel;
    if (!channel) {
      throw new Error('RabbitMQ channel is not initialized');
    }

    await channel.bindQueue(this.queueName, this.config.eventExchangeName, this.getRoutingKey(true, messageInfo));
  }

  async setupDelayQueues(): Promise<void> {
    const channel = this.channel;
    if (!channel) {
      throw new Error('RabbitMQ channel is not initialized');
    }

    let routingKey = '1.#';

    for (let n = RabbitMqTransport.DELAY_QUEUE_COUNT; n >= 0; n -= 1) {
      const queue = this.delayQueueName(n);
      const nextQueue = this.delayQueueName(n - 1);

      await channel.assertExchange(queue, 'topic', { durable: true });
      await channel.assertQueue(queue, {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: {
          'x-queue-type': 'quorum',
          'x-dead-letter-strategy': 'at-least-once',
          'x-overflow': 'reject-publish',
          'x-message-ttl': Math.trunc(Math.pow(2, n) * 1000),
          'x-dead-letter-exchange': n > 0 ? nextQueue : this.config.delayDelivery
        }
      });
      await channel.bindQueue(queue, queue, routingKey);

      routingKey = `*.${routingKey}`;
    }

    routingKey = '0.#';

    for (let n = RabbitMqTransport.DELAY_QUEUE_COUNT; n >= 1; n -= 1) {
      const queue = this.delayQueueName(n);
      const nextQueue = this.delayQueueName(n - 1);
      await channel.bindExchange(nextQueue, queue, routingKey);

      routingKey = `*.${routingKey}`;
    }

    await channel.assertExchange(this.config.delayDelivery, 'topic', { durable: true });
    await channel.bindExchange(this.config.delayDelivery, this.delayQueueName(0), routingKey);
    await channel.bindQueue(this.queueName, this.config.delayDelivery, `#.${this.queueName}`);
  }

  getRoutingKey(subscribe: boolean, messageInfo: MessageInfo): string {
    const messageType = this.messageTypeSegment(messageInfo.type);

    if (subscribe) {
      return `${messageType}.${messageInfo.endpoint}.${messageInfo.name}.${messageInfo.major}.#`;
    }

    return `${messageType}.${messageInfo.endpoint}.${messageInfo.name}.${messageInfo.major}.${messageInfo.minor}.${messageInfo.patch}`;
  }

  delayQueueName(n: number): string {
    return `${this.config.delayDelivery}.${n.toString().padStart(2, '0')}`;
  }

  private readHeaders(headers?: Message['properties']['headers']): Map<string, string> {
    const normalized = new Map<string, string>();

    if (!headers) {
      return normalized;
    }

    for (const [key, value] of Object.entries(headers as Record<string, unknown>)) {
      if (typeof value === 'string') {
        normalized.set(key, value);
        continue;
      }

      if (typeof value === 'number' || typeof value === 'boolean') {
        normalized.set(key, String(value));
        continue;
      }

      if (value instanceof Buffer) {
        normalized.set(key, value.toString('utf8'));
      }
    }

    return normalized;
  }

  private messageTypeSegment(messageType: MessageType): string {
    return messageType === MessageType.Command ? 'Command' : 'Event';
  }
}

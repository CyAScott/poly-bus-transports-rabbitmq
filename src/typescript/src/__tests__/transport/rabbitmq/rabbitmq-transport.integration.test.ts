import { randomUUID } from 'node:crypto';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, jest } from '@jest/globals';
import amqp, { type Channel, type ChannelModel } from 'amqplib';
import {
  Headers,
  MessageInfo,
  MessageType,
  type IPolyBus,
  IncomingMessage,
  type IncomingTransaction,
  type OutgoingTransaction,
  type Transaction
} from 'poly-bus';
import { RabbitMqConfig } from '../../../transport/rabbitmq/rabbitmq-config';
import { RabbitMqTransport } from '../../../transport/rabbitmq/rabbitmq-transport';

const baseConnectionString = process.env.RABBITMQ_CONNECTION_STRING ?? 'amqp://guest:guest@localhost:5672';

function encodePathSegment(value: string): string {
  return encodeURIComponent(value).replace(/[!'()*]/g, (character) => `%${character.charCodeAt(0).toString(16).toUpperCase()}`);
}

function getManagementBaseUrl(connectionString: string): string {
  if (process.env.RABBITMQ_MANAGEMENT_URL) {
    return process.env.RABBITMQ_MANAGEMENT_URL;
  }

  const connection = new URL(connectionString);
  const protocol = connection.protocol === 'amqps:' ? 'https:' : 'http:';
  const port = connection.port === '5671' ? '15671' : '15672';
  return `${protocol}//${connection.hostname}:${port}`;
}

async function callManagementApi(
  managementBaseUrl: string,
  username: string,
  password: string,
  path: string,
  method: 'PUT' | 'DELETE',
  body?: object
): Promise<void> {
  const authToken = Buffer.from(`${username}:${password}`, 'utf8').toString('base64');
  const response = await fetch(`${managementBaseUrl}${path}`, {
    method,
    headers: {
      Authorization: `Basic ${authToken}`,
      'Content-Type': 'application/json'
    },
    body: body ? JSON.stringify(body) : undefined
  });

  if (!response.ok) {
    const responseText = await response.text();
    throw new Error(`RabbitMQ management API ${method} ${path} failed with ${response.status}: ${responseText}`);
  }
}

async function createTestVirtualHost(connectionString: string, vhost: string): Promise<string> {
  const connection = new URL(connectionString);
  const username = decodeURIComponent(connection.username || 'guest');
  const password = decodeURIComponent(connection.password || 'guest');
  const managementBaseUrl = getManagementBaseUrl(connectionString);
  const encodedVhost = encodePathSegment(vhost);
  const encodedUser = encodePathSegment(username);

  await callManagementApi(managementBaseUrl, username, password, `/api/vhosts/${encodedVhost}`, 'PUT');
  await callManagementApi(
    managementBaseUrl,
    username,
    password,
    `/api/permissions/${encodedVhost}/${encodedUser}`,
    'PUT',
    {
      configure: '.*',
      write: '.*',
      read: '.*'
    }
  );

  connection.pathname = `/${vhost}`;
  connection.search = '';
  connection.hash = '';
  return connection.toString();
}

async function deleteTestVirtualHost(connectionString: string, vhost: string): Promise<void> {
  const connection = new URL(connectionString);
  const username = decodeURIComponent(connection.username || 'guest');
  const password = decodeURIComponent(connection.password || 'guest');
  const managementBaseUrl = getManagementBaseUrl(connectionString);
  const encodedVhost = encodePathSegment(vhost);

  await callManagementApi(managementBaseUrl, username, password, `/api/vhosts/${encodedVhost}`, 'DELETE');
}

function createHeader(messageInfo: MessageInfo): string {
  return `${messageInfo.type}.${messageInfo.endpoint}.${messageInfo.name}.${messageInfo.major}.${messageInfo.minor}.${messageInfo.patch}`;
}

function createBusStub(
  name: string,
  onIncomingMessage: (message: IncomingMessage) => void
): IPolyBus {
  return {
    name,
    properties: new Map<string, object>(),
    transport: {} as never,
    incomingPipeline: [],
    outgoingPipeline: [],
    messages: {
      getHeaderByMessageInfo: (messageInfo: MessageInfo) => createHeader(messageInfo),
      getTypeByMessageInfo: () => class TestMessage {},
      getMessageInfo: () => new MessageInfo(MessageType.Command, name, 'created', 1, 0, 0),
      add: () => new MessageInfo(MessageType.Command, name, 'created', 1, 0, 0)
    } as never,
    createIncomingTransaction: async (message: IncomingMessage) => {
      onIncomingMessage(message);
      return {
        commit: async () => undefined
      } as IncomingTransaction;
    },
    createOutgoingTransaction: async () => ({
      outgoingMessages: []
    } as unknown as OutgoingTransaction),
    send: async (_transaction: Transaction) => undefined,
    start: async () => undefined,
    stop: async () => undefined
  } as IPolyBus;
}

function withTimeout<T>(promise: Promise<T>, timeoutMs = 20_000): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timeout = setTimeout(() => {
      reject(new Error(`Timed out after ${timeoutMs}ms waiting for RabbitMQ message`));
    }, timeoutMs);

    promise
      .then((value) => {
        clearTimeout(timeout);
        resolve(value);
      })
      .catch((error: unknown) => {
        clearTimeout(timeout);
        reject(error);
      });
  });
}

describe('RabbitMqTransport integration', () => {
  let connectionString: string;
  let testVirtualHostName: string;

  let transport: RabbitMqTransport;
  let queueName: string;
  let receivedResolve: ((message: IncomingMessage) => void) | null;
  let receivedReject: ((error: unknown) => void) | null;
  let receivedMessagePromise: Promise<IncomingMessage>;
  let parserSpy: jest.SpiedFunction<typeof MessageInfo.getAttributeFromHeader>;
  let publisherConnection: ChannelModel | null;
  let publisherChannel: Channel | null;

  beforeAll(async () => {
    testVirtualHostName = `ts-rabbitmq-integration-${randomUUID()}`;
    connectionString = await createTestVirtualHost(baseConnectionString, testVirtualHostName);
  });

  afterAll(async () => {
    await deleteTestVirtualHost(baseConnectionString, testVirtualHostName);
  });

  beforeEach(() => {
    queueName = `ts-rabbitmq-integration-${randomUUID()}`;
    receivedMessagePromise = new Promise<IncomingMessage>((resolve, reject) => {
      receivedResolve = resolve;
      receivedReject = reject;
    });

    const bus = createBusStub(queueName, (message) => {
      receivedResolve?.(message);
    });

    const config = new RabbitMqConfig();
    config.connectionString = connectionString;
    config.queueName = queueName;
    config.deadLetterQueueName = `${queueName}.dead.letters`;
    config.log = {
      info: jest.fn(),
      error: (message: string, ...meta: unknown[]) => {
        receivedReject?.(new Error([message, ...meta.map((entry) => String(entry))].join(' ')));
      }
    };

    parserSpy = jest.spyOn(MessageInfo, 'getAttributeFromHeader').mockImplementation((header: string) => {
      const parts = header.split('.');
      if (parts.length !== 6) {
        return null;
      }

      const [typeText, endpoint, name, major, minor, patch] = parts;
      const parsedType = Number.parseInt(typeText, 10);
      if (Number.isNaN(parsedType)) {
        return null;
      }

      return new MessageInfo(
        parsedType as MessageType,
        endpoint,
        name,
        Number.parseInt(major, 10),
        Number.parseInt(minor, 10),
        Number.parseInt(patch, 10)
      );
    });

    transport = new RabbitMqTransport(config, bus);
    publisherConnection = null;
    publisherChannel = null;
  });

  afterEach(async () => {
    parserSpy.mockRestore();

    if (publisherChannel) {
      try {
        await publisherChannel.close();
      } catch {
        // Ignore shutdown failures in cleanup.
      }
      publisherChannel = null;
    }

    if (publisherConnection) {
      try {
        await publisherConnection.close();
      } catch {
        // Ignore shutdown failures in cleanup.
      }
      publisherConnection = null;
    }

    await transport.stop();
  });

  it('creates a real RabbitMQ channel and connection on start', async () => {
    await transport.start();

    expect(transport.connection).not.toBeNull();
    expect(transport.channel).not.toBeNull();
  });

  it('publishes and receives command messages through RabbitMQ', async () => {
    await transport.start();

    const messageInfo = new MessageInfo(MessageType.Command, queueName, 'created', 1, 0, 0);
    const transaction = {
      outgoingMessages: [
        {
          messageInfo,
          headers: new Map<string, string>(),
          endpoint: undefined,
          body: JSON.stringify({ id: 'integration-command' }),
          deliverAt: undefined
        }
      ]
    };

    await transport.handle(transaction as Transaction);

    const incoming = await withTimeout(receivedMessagePromise);
    expect(incoming).toBeInstanceOf(IncomingMessage);
    expect(incoming.headers.get(Headers.MessageType)).toBe(createHeader(messageInfo));
  });

  it('receives subscribed events published by a RabbitMQ producer', async () => {
    await transport.start();

    const eventInfo = new MessageInfo(MessageType.Event, 'billing', 'paid', 1, 0, 0);
    await transport.subscribe(eventInfo);

    publisherConnection = await amqp.connect(connectionString);
    publisherChannel = await publisherConnection.createChannel();
    await publisherChannel.assertExchange(transport.config.eventExchangeName, 'topic', { durable: true });

    const routingKey = transport.getRoutingKey(false, eventInfo);
    const options = {
      headers: {
        [Headers.MessageType]: createHeader(eventInfo)
      }
    };

    publisherChannel.publish(
      transport.config.eventExchangeName,
      routingKey,
      Buffer.from(JSON.stringify({ id: 'integration-event' }), 'utf8'),
      options
    );

    const incoming = await withTimeout(receivedMessagePromise);
    expect(incoming).toBeInstanceOf(IncomingMessage);
    expect(incoming.headers.get(Headers.MessageType)).toBe(createHeader(eventInfo));
  });
});

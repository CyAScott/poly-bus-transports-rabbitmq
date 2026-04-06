import { describe, expect, it, jest } from '@jest/globals';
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

function createBusStub(): IPolyBus {
  return {
    name: 'test-service',
    properties: new Map<string, object>(),
    transport: {} as never,
    incomingPipeline: [],
    outgoingPipeline: [],
    messages: {
      getHeaderByMessageInfo: () => 'Command.orders.created.1.0.0',
      getTypeByMessageInfo: () => class TestMessage {},
      getMessageInfo: () => new MessageInfo(MessageType.Command, 'orders', 'created', 1, 0, 0),
      add: () => new MessageInfo(MessageType.Command, 'orders', 'created', 1, 0, 0)
    } as never,
    createIncomingTransaction: async (_message: IncomingMessage) => ({
      commit: async () => undefined
    } as IncomingTransaction),
    createOutgoingTransaction: async () => ({
      outgoingMessages: []
    } as unknown as OutgoingTransaction),
    send: async (_transaction: Transaction) => undefined,
    start: async () => undefined,
    stop: async () => undefined
  } as IPolyBus;
}

describe('RabbitMqTransport', () => {
  it('formats publish routing keys like the .NET transport', () => {
    const config = new RabbitMqConfig();
    const transport = new RabbitMqTransport(config, createBusStub());
    const info = new MessageInfo(MessageType.Command, 'orders', 'created', 1, 2, 3);

    expect(transport.getRoutingKey(false, info)).toBe('Command.orders.created.1.2.3');
  });

  it('formats subscribe routing keys with wildcard suffix', () => {
    const config = new RabbitMqConfig();
    const transport = new RabbitMqTransport(config, createBusStub());
    const info = new MessageInfo(MessageType.Event, 'billing', 'paid', 2, 0, 0);

    expect(transport.getRoutingKey(true, info)).toBe('Event.billing.paid.2.#');
  });

  it('formats delay queue names with 2-digit suffix', () => {
    const config = new RabbitMqConfig();
    const transport = new RabbitMqTransport(config, createBusStub());

    expect(transport.delayQueueName(0)).toBe('polybus.delay.00');
    expect(transport.delayQueueName(7)).toBe('polybus.delay.07');
    expect(transport.delayQueueName(27)).toBe('polybus.delay.27');
  });

  it('publishes delayed messages to delay exchange chain', async () => {
    const config = new RabbitMqConfig();
    const transport = new RabbitMqTransport(config, createBusStub());

    const publish = jest.fn(() => true);
    transport.channel = { publish } as never;

    const outgoing = {
      messageInfo: new MessageInfo(MessageType.Command, 'orders', 'created', 1, 0, 0),
      headers: new Map<string, string>(),
      endpoint: undefined,
      body: JSON.stringify({ id: 'abc' }),
      deliverAt: new Date(Date.now() + 5_000)
    };

    const transaction = {
      outgoingMessages: [outgoing]
    };

    await transport.handle(transaction as Transaction);

    expect(publish).toHaveBeenCalledTimes(1);
    const [exchange, routingKey] = publish.mock.calls[0] as unknown as [string, string];
    expect(exchange).toBe('polybus.delay.02');
    expect(String(routingKey).endsWith('.orders')).toBe(true);
  });

  it('logs and returns when handling outgoing messages without a channel', async () => {
    const config = new RabbitMqConfig();
    const error = jest.fn();
    config.log = { info: jest.fn(), error };
    const transport = new RabbitMqTransport(config, createBusStub());

    await transport.handle({ outgoingMessages: [] } as unknown as Transaction);

    expect(error).toHaveBeenCalledWith('Cannot send message from: test-service');
  });

  it('uses direct exchange when endpoint override is provided', async () => {
    const config = new RabbitMqConfig();
    const transport = new RabbitMqTransport(config, createBusStub());
    const publish = jest.fn(() => true);
    transport.channel = { publish } as never;

    const transaction = {
      outgoingMessages: [
        {
          messageInfo: new MessageInfo(MessageType.Event, 'billing', 'paid', 1, 0, 0),
          headers: new Map<string, string>(),
          endpoint: 'billing-service',
          body: '{}',
          deliverAt: undefined
        }
      ]
    };

    await transport.handle(transaction as Transaction);

    const [exchange, routingKey] = publish.mock.calls[0] as unknown as [string, string];
    expect(exchange).toBe('polybus.direct');
    expect(routingKey).toBe('billing-service');
  });

  it('falls back to command and event exchanges when endpoint is not provided', async () => {
    const config = new RabbitMqConfig();
    const transport = new RabbitMqTransport(config, createBusStub());
    const publish = jest.fn(() => true);
    transport.channel = { publish } as never;

    const transaction = {
      outgoingMessages: [
        {
          messageInfo: new MessageInfo(MessageType.Command, 'orders', 'created', 1, 0, 0),
          headers: new Map<string, string>(),
          endpoint: undefined,
          body: '{}',
          deliverAt: undefined
        },
        {
          messageInfo: new MessageInfo(MessageType.Event, 'billing', 'paid', 1, 0, 0),
          headers: new Map<string, string>(),
          endpoint: undefined,
          body: '{}',
          deliverAt: undefined
        }
      ]
    };

    await transport.handle(transaction as Transaction);

    const firstCall = publish.mock.calls[0] as unknown as [string, string, Buffer, unknown];
    const secondCall = publish.mock.calls[1] as unknown as [string, string, Buffer, unknown];
    const firstExchange = firstCall[0];
    const secondExchange = secondCall[0];
    expect(firstExchange).toBe('polybus.commands');
    expect(secondExchange).toBe('polybus.events');
  });

  it('continues publishing when header lookup throws', async () => {
    const config = new RabbitMqConfig();
    const bus = createBusStub();
    bus.messages.getHeaderByMessageInfo = () => {
      throw new Error('missing');
    };
    const transport = new RabbitMqTransport(config, bus);
    const publish = jest.fn(() => true);
    transport.channel = { publish } as never;

    const transaction = {
      outgoingMessages: [
        {
          messageInfo: new MessageInfo(MessageType.Command, 'orders', 'created', 1, 0, 0),
          headers: new Map<string, string>(),
          endpoint: undefined,
          body: '{}',
          deliverAt: undefined
        }
      ]
    };

    await transport.handle(transaction as Transaction);

    expect(publish).toHaveBeenCalledTimes(1);
    const publishCall = publish.mock.calls[0] as unknown as [string, string, Buffer, { headers: Record<string, string> }];
    const options = publishCall[3];
    expect(options.headers[Headers.MessageType]).toBeUndefined();
  });

  it('acks incoming messages after successful commit and normalizes supported header types', async () => {
    const config = new RabbitMqConfig();
    const bus = createBusStub();
    const createIncomingTransaction = jest.fn(async (_message: IncomingMessage) => ({
      commit: async () => undefined
    } as IncomingTransaction));
    bus.createIncomingTransaction = createIncomingTransaction;
    const transport = new RabbitMqTransport(config, bus);
    const ack = jest.fn();
    transport.channel = { ack } as never;

    const messageInfo = new MessageInfo(MessageType.Command, 'orders', 'created', 1, 0, 0);
    const getAttributeFromHeaderSpy = jest
      .spyOn(MessageInfo, 'getAttributeFromHeader')
      .mockReturnValue(messageInfo);
    const message = {
      content: Buffer.from('{"id":"abc"}', 'utf8'),
      properties: {
        headers: {
          [Headers.MessageType]: bus.messages.getHeaderByMessageInfo(messageInfo),
          numberHeader: 7,
          booleanHeader: true,
          bufferHeader: Buffer.from('buf', 'utf8'),
          unsupported: { nested: true }
        }
      }
    };

    await transport.handleMessage(message as never);

    expect(createIncomingTransaction).toHaveBeenCalledTimes(1);
    const incoming = createIncomingTransaction.mock.calls[0]?.[0] as IncomingMessage;
    expect(incoming).toBeInstanceOf(IncomingMessage);
    expect(incoming.headers.get('numberHeader')).toBe('7');
    expect(incoming.headers.get('booleanHeader')).toBe('true');
    expect(incoming.headers.get('bufferHeader')).toBe('buf');
    expect(incoming.headers.has('unsupported')).toBe(false);
    expect(ack).toHaveBeenCalledTimes(1);
    getAttributeFromHeaderSpy.mockRestore();
  });

  it('logs an error for incoming messages with missing or invalid message type header', async () => {
    const config = new RabbitMqConfig();
    const error = jest.fn();
    config.log = { info: jest.fn(), error };

    const transport = new RabbitMqTransport(config, createBusStub());
    transport.channel = { ack: jest.fn() } as never;

    const message = {
      content: Buffer.from('{}', 'utf8'),
      properties: {
        headers: {}
      }
    };

    await transport.handleMessage(message as never);

    expect(error).toHaveBeenCalledTimes(1);
    const [loggedMessage] = error.mock.calls[0] as [string];
    expect(loggedMessage).toContain('Missing or invalid message header');
  });

  it('skips incoming handling when message is null', async () => {
    const config = new RabbitMqConfig();
    const transport = new RabbitMqTransport(config, createBusStub());
    transport.channel = { ack: jest.fn() } as never;

    await transport.handleMessage(null);

    expect((transport.channel as never as { ack: jest.Mock }).ack).not.toHaveBeenCalled();
  });

  it('throws when subscribing without an initialized channel', async () => {
    const config = new RabbitMqConfig();
    const transport = new RabbitMqTransport(config, createBusStub());
    const info = new MessageInfo(MessageType.Event, 'billing', 'paid', 1, 0, 0);

    await expect(transport.subscribe(info)).rejects.toThrow('RabbitMQ channel is not initialized');
  });

  it('binds the queue to the event exchange when subscribing', async () => {
    const config = new RabbitMqConfig();
    const transport = new RabbitMqTransport(config, createBusStub());
    const bindQueue = jest.fn(async () => undefined);
    transport.channel = { bindQueue } as never;

    const info = new MessageInfo(MessageType.Event, 'billing', 'paid', 1, 0, 0);
    await transport.subscribe(info);

    expect(bindQueue).toHaveBeenCalledWith('test-service', 'polybus.events', 'Event.billing.paid.1.#');
  });

  it('throws when setting up delay queues without an initialized channel', async () => {
    const config = new RabbitMqConfig();
    const transport = new RabbitMqTransport(config, createBusStub());

    await expect(transport.setupDelayQueues()).rejects.toThrow('RabbitMQ channel is not initialized');
  });

  it('clears channel and connection even when close throws', async () => {
    const config = new RabbitMqConfig();
    const transport = new RabbitMqTransport(config, createBusStub());

    transport.channel = {
      close: jest.fn(async () => {
        throw new Error('close channel failure');
      })
    } as never;

    transport.connection = {
      close: jest.fn(async () => {
        throw new Error('close connection failure');
      })
    } as never;

    await transport.stop();

    expect(transport.channel).toBeNull();
    expect(transport.connection).toBeNull();
  });
});

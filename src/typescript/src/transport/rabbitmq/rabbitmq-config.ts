import type { IPolyBus, ITransport, PolyBusBuilder } from 'poly-bus';
import { RabbitMqTransport } from './rabbitmq-transport';

export interface RabbitMqLogger {
  info(message: string, ...meta: unknown[]): void;
  error(message: string, ...meta: unknown[]): void;
}

class NoOpLogger implements RabbitMqLogger {
  info(_message: string, ..._meta: unknown[]): void {
    // Intentionally empty.
  }

  error(_message: string, ..._meta: unknown[]): void {
    // Intentionally empty.
  }
}

export class RabbitMqConfig {
  readonly queueArguments: Record<string, unknown> = {
    'x-queue-type': 'quorum'
  };

  log: RabbitMqLogger = new NoOpLogger();
  networkRecoveryIntervalMs = 10_000;
  commandExchangeName = 'polybus.commands';
  delayDelivery = 'polybus.delay';
  directExchangeName = 'polybus.direct';
  eventExchangeName = 'polybus.events';
  clientProvidedName?: string;
  connectionString = '';
  deadLetterQueueName?: string;
  queueName?: string;

  async create(_builder: PolyBusBuilder, bus: IPolyBus): Promise<ITransport> {
    this.log.info(`Creating RabbitMQ transport for: ${this.queueName ?? bus.name}`);
    return new RabbitMqTransport(this, bus);
  }
}

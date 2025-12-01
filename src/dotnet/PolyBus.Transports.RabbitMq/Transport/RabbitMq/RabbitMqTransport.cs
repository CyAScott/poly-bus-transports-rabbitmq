using System.Collections;
using System.Text;
using Microsoft.Extensions.Logging;
using PolyBus.Transport.Transactions;
using PolyBus.Transport.Transactions.Messages;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace PolyBus.Transport.RabbitMq;

public class RabbitMqTransport(RabbitMqConfig config, IPolyBus bus) : ITransport
{
    public IChannel? Channel {get; protected set; }
    public IConnection? Connection { get; protected set; }
    public RabbitMqConfig Config => config;
    public bool SupportsCommandMessages => true;
    public bool SupportsDelayedCommands => true;
    public bool SupportsSubscriptions => true;
    public const int DelayQueueCount = MaxNumberOfBitsToUse - 1;
    public const int MaxNumberOfBitsToUse = 28;
    public string DeadLetterEndpoint { get; } = config.DeadLetterQueueName ?? $"{bus.Name}.dead.letters";
    public string QueueName { get; } = config.QueueName ?? bus.Name;

    public virtual async Task HandleMessage(object sender, BasicDeliverEventArgs @event)
    {
        try
        {
            var headers = @event.BasicProperties.Headers
                    ?.Where(it => it.Value is byte[])
                    .ToDictionary(it => it.Key, it => Encoding.UTF8.GetString((byte[])it.Value!))
                ?? new Dictionary<string, string>();

            var header = headers.GetValueOrDefault(Headers.MessageType, string.Empty);
            
            var messageInfo = MessageInfo.GetAttributeFromHeader(header)
                ?? throw new InvalidOperationException($"Missing or invalid message header for message on queue: {QueueName}");

            var incomingMessage = new IncomingMessage(bus, Encoding.UTF8.GetString(@event.Body.Span), messageInfo)
            {
                Headers = headers
            };

            var transaction = await bus.CreateIncomingTransaction(incomingMessage);

            await transaction.Commit();
            
            await Channel!.BasicAckAsync(@event.DeliveryTag, false);
        }
        catch (Exception error)
        {
            config.Log.LogError(error, error.Message);
        }
    }

    public virtual async Task Handle(Transaction transaction)
    {
        var channel = Channel;
        if (channel == null)
        {
            config.Log.LogError("Cannot send message from: {QueueName}", QueueName);
            return;
        }
        
        var messages = new List<(BasicProperties Properties, string RoutingKey, string Exchange, byte[] Body)>();

        foreach (var outgoingMessage in transaction.OutgoingMessages)
        {
            // Prepare headers and properties
            var header = outgoingMessage.Bus.Messages.GetHeaderByMessageInfo(outgoingMessage.MessageInfo);
            if (header != null)
            {
                outgoingMessage.Headers[Headers.MessageType] = header;
            }
            var properties = new BasicProperties
            {
                Headers = outgoingMessage.Headers.ToDictionary(it => it.Key, it => (object?)it.Value)
            };

            // Determine exchange
            var exchange = config.DirectExchangeName;
            if (outgoingMessage.Endpoint == null)
            {
                exchange = outgoingMessage.MessageInfo.Type == MessageType.Command
                    ? config.CommandExchangeName
                    : config.EventExchangeName;
            }

            // determine routing key
            var routingKey = outgoingMessage.Endpoint ?? GetRoutingKey(false, outgoingMessage.MessageInfo);
            if (outgoingMessage.DeliverAt != null)
            {
                var receiveTime = outgoingMessage.DeliverAt.Value;
                var delay = receiveTime - DateTime.UtcNow;
                var delayInSeconds = Convert.ToInt32(delay.TotalSeconds);

                if (delayInSeconds > 0)
                {
                    var bitArray = new BitArray([delayInSeconds]);
                    var sb = new StringBuilder();
                    var startingDelayQueue = 0;

                    for (var n = DelayQueueCount; n >= 0; n--)
                    {
                        if (startingDelayQueue == 0 && bitArray[n])
                        {
                            startingDelayQueue = n;
                        }

                        sb.Append(bitArray[n] ? "1." : "0.");
                    }

                    sb.Append(outgoingMessage.Endpoint ?? outgoingMessage.MessageInfo.Endpoint);

                    routingKey = sb.ToString();
                    exchange = DelayQueueName(startingDelayQueue);
                }
            }

            messages.Add((properties, routingKey, exchange, Encoding.UTF8.GetBytes(outgoingMessage.Body)));
        }

        foreach (var (properties, routingKey, exchange, body) in messages)
        {
            config.Log.LogInformation("Publishing to {exchange} using routing key {routingKey}", exchange, routingKey);
            await channel.BasicPublishAsync(
                routingKey: routingKey,
                exchange: exchange,
                body: body,
                mandatory: false,
                basicProperties: properties);
        }
    }

    public virtual async Task Start()
    {
        if (Channel != null)
        {
            config.Log.LogError("RabbitMQ channel is already started for: {QueueName}", QueueName);
            return;
        }

        config.Log.LogInformation("Starting RabbitMQ channel for: {QueueName}", QueueName);

        var connectionString = new Uri(config.ConnectionString);
        var factory = new ConnectionFactory
        {
            NetworkRecoveryInterval = config.NetworkRecoveryInterval,
            ClientProvidedName = config.ClientProvidedName ?? QueueName,
            Uri = connectionString,
            VirtualHost = connectionString.LocalPath.Equals("/") ? "/" : connectionString.LocalPath.TrimStart('/')
        };

        var endpoints = new List<AmqpTcpEndpoint>
        {
            new(connectionString.Host, connectionString.Port)
        };

        Connection = await factory.CreateConnectionAsync(endpoints);
        Channel = await Connection.CreateChannelAsync();

        // Declare queue
        await Channel.QueueDeclareAsync(
            queue: QueueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: config.QueueArguments);

        /* Declare command, direct, and event exchanges
         * These exchanges are used for normal message routing.
         */
        await Channel.ExchangeDeclareAsync(
            exchange: config.CommandExchangeName,
            type: ExchangeType.Topic,
            durable: true);
        await Channel.QueueBindAsync(
            queue: QueueName,
            exchange: config.CommandExchangeName,
            routingKey: $"{MessageType.Command}.{QueueName}.#");
        await Channel.ExchangeDeclareAsync(
            exchange: config.DirectExchangeName,
            type: ExchangeType.Topic,
            durable: true);
        await Channel.QueueBindAsync(
            queue: QueueName,
            exchange: config.DirectExchangeName,
            routingKey: QueueName);
        await Channel.ExchangeDeclareAsync(
            exchange: config.EventExchangeName,
            type: ExchangeType.Topic,
            durable: true);

        // Declare dead letter queue
        await Channel.QueueDeclareAsync(
            queue: DeadLetterEndpoint,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: config.QueueArguments);
        await Channel.QueueBindAsync(
            queue: DeadLetterEndpoint,
            exchange: config.DirectExchangeName,
            routingKey: DeadLetterEndpoint);

        // Set up delayed delivery exchanges and queues
        await SetupDelayQueues();

        // Set up consumer
        var basicConsumer = new AsyncEventingBasicConsumer(Channel);
        basicConsumer.ReceivedAsync += HandleMessage;
        await Channel.BasicConsumeAsync(QueueName, false, basicConsumer);
    }

    public virtual async Task Stop()
    {
        // Close main channel
        if (Channel != null)
        {
            try
            {
                await Channel.CloseAsync();
                await Channel.DisposeAsync();
            }
            catch
            {
                // Ignore errors during shutdown
            }
            Channel = null;
        }

        // Close connection
        if (Connection != null)
        {
            try
            {
                await Connection.CloseAsync();
                await Connection.DisposeAsync();
            }
            catch
            {
                // Ignore errors during shutdown
            }
            Connection = null;
        }
    }

    public virtual async Task Subscribe(MessageInfo messageInfo)
    {
        var channel = Channel ?? throw new InvalidOperationException("RabbitMQ channel is not initialized");

        // Bind queue to exchange
        await channel.QueueBindAsync(
            queue: QueueName,
            exchange: config.EventExchangeName,
            routingKey: GetRoutingKey(true, messageInfo));
    }

    public virtual async Task SetupDelayQueues()
    {
        var channel = Channel!;
        
        /* Each queue has a TTL of 2^N seconds where N is the index.
         * When a message expires in N queue, it is dead-lettered to N-1 exchange.
         * The routing key used to route the message to N queue is a bit pattern representing
         * the delay in seconds, where each bit corresponds to a N.
         * A '1' bit means the message should be routed to that N, while a '0' bit means it should skip that N queue.
         * For example, to achieve a delay of 13 seconds (binary 1101), the routing key would be "1.1.0.1".
         * After passing through queue 3 (8s) and queue 2 (4s), the message skips queue 1 (2s) and goes to queue 0 (1s),
         * resulting in a total delay of 8 + 4 + 0 + 1 = 13 seconds.
         * Finally, queue 0 dead-letters to the polybus.delay exchange, which routes to the final destination queue.
         */

        var routingKey = "1.#";

        for (var n = DelayQueueCount; n >= 0; n--)
        {
            var queue = DelayQueueName(n);
            var nextQueue = DelayQueueName(n - 1);

            await channel.ExchangeDeclareAsync(queue, ExchangeType.Topic, true);

            await channel.QueueDeclareAsync(
                queue: queue, 
                durable: true, 
                exclusive: false,
                autoDelete: false,
                arguments: new Dictionary<string, object?>
                {
                    { "x-queue-type", "quorum" },
                    { "x-dead-letter-strategy", "at-least-once" },
                    { "x-overflow", "reject-publish" },
                    { "x-message-ttl", Convert.ToInt64(Math.Pow(2, n)) * 1000 },
                    { "x-dead-letter-exchange", n > 0 ? nextQueue : Config.DelayDelivery }
                });
            await channel.QueueBindAsync(
                queue: queue,
                exchange: queue,
                routingKey: routingKey);

            routingKey = "*." + routingKey;
        }

        routingKey = "0.#";

        for (var n = DelayQueueCount; n >= 1; n--)
        {
            var queue = DelayQueueName(n);
            var nextQueue = DelayQueueName(n - 1);

            await channel.ExchangeBindAsync(
                destination: nextQueue,
                source: queue,
                routingKey: routingKey);

            routingKey = "*." + routingKey;
        }

        await channel.ExchangeDeclareAsync(
            exchange: Config.DelayDelivery,
            type: ExchangeType.Topic,
            durable: true);
        await channel.ExchangeBindAsync(
            destination: Config.DelayDelivery, 
            source: DelayQueueName(0),
            routingKey: routingKey);
        await channel.QueueBindAsync(
            queue: QueueName,
            exchange: Config.DelayDelivery,
            routingKey: $"#.{QueueName}");
    }

    public virtual string GetRoutingKey(bool subscribe, MessageInfo messageInfo) =>
        subscribe
        ? $"{messageInfo.Type}.{messageInfo.Endpoint}.{messageInfo.Name}.{messageInfo.Major}.#"
        : $"{messageInfo.Type}.{messageInfo.Endpoint}.{messageInfo.Name}.{messageInfo.Major}.{messageInfo.Minor}.{messageInfo.Patch}";

    public virtual string DelayQueueName(int n) => $"{config.DelayDelivery}.{n:D2}";
}
using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace PolyBus.Transport.RabbitMq;

[DebuggerStepThrough]
public class RabbitMqConfig
{
    public virtual Task<ITransport> Create(PolyBusBuilder builder, IPolyBus bus)
    {
        Log.LogInformation("Creating RabbitMQ transport for: {QueueName}", QueueName ?? bus.Name);
        return Task.FromResult((ITransport) new RabbitMqTransport(this, bus));
    }

    public Dictionary<string, object?> QueueArguments { get; set; } = new()
    {
        { "x-queue-type", "quorum" }
    };

    public ILogger<RabbitMqTransport> Log { get; set; } = NullLogger<RabbitMqTransport>.Instance;

    public TimeSpan NetworkRecoveryInterval { get; set; } = TimeSpan.FromSeconds(10);

    public string CommandExchangeName { get; set; } = "polybus.commands";

    public string DelayDelivery { get; set; } = "polybus.delay";

    public string DirectExchangeName { get; set; } = "polybus.direct";

    public string EventExchangeName { get; set; } = "polybus.events";

    public string? ClientProvidedName { get; set; }

    public string ConnectionString { get; set; } = string.Empty;

    public string? DeadLetterQueueName { get; set; }

    public string? QueueName { get; set; }
}
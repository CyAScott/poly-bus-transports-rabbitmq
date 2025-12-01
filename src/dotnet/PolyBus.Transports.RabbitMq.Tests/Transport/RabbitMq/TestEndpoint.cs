using System.Diagnostics;
using PolyBus.Transport.Transactions;

namespace PolyBus.Transport.RabbitMq;

[DebuggerStepThrough]
class TestEndpoint
{
    public Func<IncomingTransaction, Task> OnMessageReceived { get; set; } = _ => Task.CompletedTask;
    public IPolyBus Bus { get; set; } = null!;
    public PolyBusBuilder Builder { get; } = new();
    public RabbitMqConfig Config { get; } = new();
    public RabbitMqTransport Transport => (RabbitMqTransport)Bus.Transport;
    public async Task Handler(IncomingTransaction transaction, Func<Task> next)
    {
        await OnMessageReceived(transaction);
        await next();
    }
}
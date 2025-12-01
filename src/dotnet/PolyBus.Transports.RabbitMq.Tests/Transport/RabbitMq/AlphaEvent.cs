using PolyBus.Transport.Transactions.Messages;

namespace PolyBus.Transport.RabbitMq;

[MessageInfo(MessageType.Event, "alpha", "AlphaEvent", 1, 0, 0)]
class AlphaEvent
{
    public required string Name { get; set; }
}
using PolyBus.Transport.Transactions.Messages;

namespace PolyBus.Transport.RabbitMq;

[MessageInfo(MessageType.Command, "alpha", "AlphaCommand", 1, 0, 0)]
class AlphaCommand
{
    public required string Name { get; set; }
}
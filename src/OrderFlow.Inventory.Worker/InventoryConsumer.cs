using Microsoft.Extensions.Options;
using OrderFlow.Contracts;
using OrderFlow.Contracts.Events;
using OrderFlow.Messaging;

namespace OrderFlow.Inventory.Worker;

/// <summary>
/// Consome os pedidos criados e "reserva o estoque".
/// Roda no seu próprio grupo de consumidores (ver appsettings), então recebe
/// uma cópia de TODO pedido — independente do worker de notificação.
/// </summary>
public sealed class InventoryConsumer : KafkaConsumerBackgroundService<OrderCreated>
{
    public InventoryConsumer(
        IOptions<KafkaConsumerSettings> settings,
        IIdempotencyStore idempotency,
        ILoggerFactory loggerFactory)
        : base(settings, idempotency, loggerFactory)
    {
    }

    protected override string Topic => Topics.OrdersCreated;

    protected override async Task HandleAsync(OrderCreated order, CancellationToken cancellationToken)
    {
        Logger.LogInformation(
            "📦 Reservando estoque | pedido={OrderId} itens={ItemCount}",
            order.OrderId, order.Items.Count);

        // Simula o custo de consultar e atualizar o estoque.
        await Task.Delay(120, cancellationToken);

        Logger.LogInformation("✅ Estoque reservado | pedido={OrderId}", order.OrderId);
    }
}

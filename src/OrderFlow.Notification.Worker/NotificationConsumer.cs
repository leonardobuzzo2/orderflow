using Microsoft.Extensions.Options;
using OrderFlow.Contracts;
using OrderFlow.Contracts.Events;
using OrderFlow.Messaging;

namespace OrderFlow.Notification.Worker;

/// <summary>
/// Consome os pedidos criados e "envia o e-mail de confirmação".
/// Grupo de consumidores próprio: recebe cada pedido em paralelo ao worker
/// de estoque, sem um saber do outro.
/// </summary>
public sealed class NotificationConsumer : KafkaConsumerBackgroundService<OrderCreated>
{
    public NotificationConsumer(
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
            "✉️  Enviando confirmação | pedido={OrderId} para={Email} total={Total:C}",
            order.OrderId, order.CustomerEmail, order.Total);

        // Simula o custo de chamar um provedor de e-mail externo.
        await Task.Delay(200, cancellationToken);

        Logger.LogInformation("✅ E-mail enviado | pedido={OrderId}", order.OrderId);
    }
}

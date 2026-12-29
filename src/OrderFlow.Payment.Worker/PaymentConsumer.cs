using Microsoft.Extensions.Options;
using OrderFlow.Contracts;
using OrderFlow.Contracts.Events;
using OrderFlow.Messaging;

namespace OrderFlow.Payment.Worker;

/// <summary>
/// Consome os pedidos criados e "autoriza o pagamento".
///
/// Demonstra a extensibilidade do modelo event-driven: este serviço foi
/// adicionado DEPOIS, assinando o mesmo tópico em um novo grupo de consumidores
/// (payment-service), sem que a API ou os outros workers mudassem uma linha.
/// </summary>
public sealed class PaymentConsumer : KafkaConsumerBackgroundService<OrderCreated>
{
    public PaymentConsumer(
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
            "💳 Autorizando pagamento | pedido={OrderId} valor={Total:C}",
            order.OrderId, order.Total);

        // Simula a chamada ao gateway de pagamento.
        await Task.Delay(180, cancellationToken);

        Logger.LogInformation("✅ Pagamento autorizado | pedido={OrderId}", order.OrderId);
    }
}

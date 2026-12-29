using System.Diagnostics;
using OrderFlow.Api;
using OrderFlow.Contracts;
using OrderFlow.Contracts.Events;
using OrderFlow.Messaging;

var builder = WebApplication.CreateBuilder(args);

// Registra o produtor Kafka (lê a seção "Kafka" do appsettings.json).
builder.Services.AddKafkaProducer(builder.Configuration);

var app = builder.Build();

// ---------------------------------------------------------------------------
// Health check simples
// ---------------------------------------------------------------------------
app.MapGet("/", () => Results.Ok(new { service = "OrderFlow.Api", status = "up" }));

// ---------------------------------------------------------------------------
// CAMINHO EVENT-DRIVEN (o jeito rápido)
//
// A API só valida, publica o evento no Kafka e responde 202 Accepted NA HORA.
// Estoque, notificação e pagamento acontecem depois, em paralelo, nos workers.
// O tempo de resposta NÃO depende de quão lento é cada um desses passos.
// ---------------------------------------------------------------------------
app.MapPost("/orders", async (CreateOrderRequest request, IEventProducer producer, CancellationToken ct) =>
{
    if (!request.TryValidate(out var error))
        return Results.BadRequest(new { error });

    var order = new OrderCreated(
        OrderId: Guid.NewGuid(),
        CustomerEmail: request.CustomerEmail,
        Items: request.Items
            .Select(i => new OrderItem(i.Sku, i.Name, i.Quantity, i.UnitPrice))
            .ToList(),
        Total: request.CalculateTotal(),
        CreatedAt: DateTimeOffset.UtcNow);

    // Chave = OrderId garante que tudo de um mesmo pedido fique na mesma
    // partição e seja processado em ordem.
    await producer.PublishAsync(Topics.OrdersCreated, order.OrderId.ToString(), order, ct);

    // 202 = "aceitei, estou processando". O cliente não espera o trabalho pesado.
    return Results.Accepted(
        $"/orders/{order.OrderId}",
        new { orderId = order.OrderId, status = "accepted", order.Total });
});

// ---------------------------------------------------------------------------
// CAMINHO SÍNCRONO (o jeito antigo, só para comparação no README)
//
// Faz estoque + notificação + pagamento INLINE, um atrás do outro. O cliente
// fica esperando a soma de todos os tempos. É isso que o Kafka elimina.
// ---------------------------------------------------------------------------
app.MapPost("/orders/sync", async (CreateOrderRequest request, CancellationToken ct) =>
{
    if (!request.TryValidate(out var error))
        return Results.BadRequest(new { error });

    var sw = Stopwatch.StartNew();
    var orderId = Guid.NewGuid();

    // Simula o custo real de cada passo feito de forma bloqueante.
    await Task.Delay(120, ct); // reservar estoque
    await Task.Delay(200, ct); // enviar e-mail de confirmação
    await Task.Delay(180, ct); // autorizar pagamento

    sw.Stop();

    return Results.Ok(new
    {
        orderId,
        status = "completed",
        elapsedMs = sw.ElapsedMilliseconds
    });
});

app.Run();

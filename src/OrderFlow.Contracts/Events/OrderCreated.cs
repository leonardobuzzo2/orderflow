namespace OrderFlow.Contracts.Events;

/// <summary>
/// Evento publicado no Kafka toda vez que um pedido é criado.
///
/// É um "fato" imutável que já aconteceu — por isso o nome no passado
/// (OrderCreated). Vários consumidores independentes vão reagir a ele
/// (estoque, notificação, etc.) sem que a API precise conhecê-los.
/// </summary>
/// <param name="OrderId">Identificador único do pedido.</param>
/// <param name="CustomerEmail">E-mail do cliente (usado pela notificação).</param>
/// <param name="Items">Itens do pedido.</param>
/// <param name="Total">Valor total do pedido.</param>
/// <param name="CreatedAt">Momento em que o pedido foi criado.</param>
public sealed record OrderCreated(
    Guid OrderId,
    string CustomerEmail,
    IReadOnlyList<OrderItem> Items,
    decimal Total,
    DateTimeOffset CreatedAt);

/// <summary>Um item dentro de um pedido.</summary>
/// <param name="Sku">Código do produto.</param>
/// <param name="Name">Nome do produto.</param>
/// <param name="Quantity">Quantidade pedida.</param>
/// <param name="UnitPrice">Preço unitário.</param>
public sealed record OrderItem(
    string Sku,
    string Name,
    int Quantity,
    decimal UnitPrice);

namespace OrderFlow.Contracts;

/// <summary>
/// Nomes dos tópicos do Kafka usados na aplicação.
/// Centralizar aqui evita "strings mágicas" espalhadas e garante que
/// produtor e consumidores apontem exatamente para o mesmo tópico.
/// </summary>
public static class Topics
{
    /// <summary>Tópico onde a API publica cada novo pedido criado.</summary>
    public const string OrdersCreated = "orders.created";
}

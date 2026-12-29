namespace OrderFlow.Messaging;

/// <summary>
/// Abstração para publicar eventos no Kafka. A API depende dessa interface,
/// não da implementação concreta — facilita testes e troca de tecnologia.
/// </summary>
public interface IEventProducer
{
    /// <summary>
    /// Publica <paramref name="message"/> (serializado em JSON) no tópico informado.
    /// </summary>
    /// <param name="topic">Tópico de destino.</param>
    /// <param name="key">
    /// Chave da mensagem. O Kafka garante ordem POR chave: tudo com a mesma chave
    /// cai na mesma partição e é processado em ordem (ex.: usar o OrderId).
    /// </param>
    /// <param name="message">O evento a publicar.</param>
    /// <param name="cancellationToken">Token de cancelamento.</param>
    Task PublishAsync<T>(string topic, string key, T message, CancellationToken cancellationToken = default);
}

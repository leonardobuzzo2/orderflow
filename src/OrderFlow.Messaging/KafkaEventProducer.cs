using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace OrderFlow.Messaging;

/// <summary>
/// Implementação de <see cref="IEventProducer"/> usando Confluent.Kafka.
///
/// É registrada como Singleton: o <see cref="IProducer{TKey,TValue}"/> é
/// thread-safe, mantém conexões abertas e faz batching internamente — criar
/// um por requisição seria lento e desperdiçaria conexões.
/// </summary>
public sealed class KafkaEventProducer : IEventProducer, IDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly IProducer<string, string> _producer;
    private readonly ILogger<KafkaEventProducer> _logger;

    public KafkaEventProducer(IOptions<KafkaSettings> options, ILogger<KafkaEventProducer> logger)
    {
        _logger = logger;

        var config = new ProducerConfig
        {
            BootstrapServers = options.Value.BootstrapServers,

            // Acks.All + idempotência = entrega confiável e sem duplicatas na
            // escrita, mantendo a ordem por partição. É o padrão seguro para
            // eventos de negócio que NÃO podem ser perdidos (um pedido).
            Acks = Acks.All,
            EnableIdempotence = true
        };

        _producer = new ProducerBuilder<string, string>(config).Build();
    }

    public async Task PublishAsync<T>(string topic, string key, T message, CancellationToken cancellationToken = default)
    {
        var payload = JsonSerializer.Serialize(message, JsonOptions);

        var result = await _producer.ProduceAsync(
            topic,
            new Message<string, string> { Key = key, Value = payload },
            cancellationToken);

        _logger.LogInformation(
            "Evento publicado | tópico={Topic} chave={Key} partição={Partition} offset={Offset}",
            topic, key, result.Partition.Value, result.Offset.Value);
    }

    public void Dispose()
    {
        // Garante que mensagens em buffer sejam enviadas antes de encerrar.
        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
    }
}

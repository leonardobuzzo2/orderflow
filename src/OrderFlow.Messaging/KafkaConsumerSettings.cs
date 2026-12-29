using Confluent.Kafka;

namespace OrderFlow.Messaging;

/// <summary>
/// Configuração do consumidor Kafka, lida da seção "Kafka" do appsettings.json.
/// Cada worker usa um <see cref="GroupId"/> diferente — é isso que faz o Kafka
/// entregar uma cópia do mesmo pedido para CADA serviço (fan-out).
/// </summary>
public sealed class KafkaConsumerSettings
{
    public const string SectionName = "Kafka";

    /// <summary>Endereço do(s) broker(s) Kafka. Ex.: "localhost:9092".</summary>
    public string BootstrapServers { get; set; } = "localhost:9092";

    /// <summary>
    /// Grupo de consumidores. Consumidores no MESMO grupo dividem as mensagens
    /// (escala horizontal). Grupos DIFERENTES recebem, cada um, todas as mensagens.
    /// </summary>
    public string GroupId { get; set; } = "default-group";

    /// <summary>
    /// O que fazer quando o grupo não tem offset salvo: começar do início
    /// (Earliest) ou só mensagens novas (Latest).
    /// </summary>
    public AutoOffsetReset AutoOffsetReset { get; set; } = AutoOffsetReset.Earliest;

    /// <summary>
    /// Quantas vezes tentar processar uma mensagem antes de desistir.
    /// Entre as tentativas há um backoff crescente.
    /// </summary>
    public int MaxDeliveryAttempts { get; set; } = 3;

    /// <summary>
    /// Se verdadeiro, mensagens que estouram <see cref="MaxDeliveryAttempts"/>
    /// são enviadas para um tópico de "quarentena" (Dead Letter Topic) em vez
    /// de travar a partição. O DLT se chama "{tópico}.DLT".
    /// </summary>
    public bool EnableDeadLetter { get; set; } = true;
}

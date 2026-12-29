namespace OrderFlow.Messaging;

/// <summary>
/// Configuração do produtor Kafka, lida da seção "Kafka" do appsettings.json.
/// </summary>
public sealed class KafkaSettings
{
    public const string SectionName = "Kafka";

    /// <summary>
    /// Endereço do(s) broker(s) Kafka. Ex.: "localhost:9092".
    /// </summary>
    public string BootstrapServers { get; set; } = "localhost:9092";
}

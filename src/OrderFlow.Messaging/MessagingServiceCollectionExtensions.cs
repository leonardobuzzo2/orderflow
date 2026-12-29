using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace OrderFlow.Messaging;

/// <summary>
/// Atalhos de registro no contêiner de DI, para o Program.cs ficar enxuto.
/// </summary>
public static class MessagingServiceCollectionExtensions
{
    /// <summary>
    /// Registra o produtor Kafka (<see cref="IEventProducer"/>) como Singleton
    /// e faz o binding da seção "Kafka" do appsettings.
    /// </summary>
    public static IServiceCollection AddKafkaProducer(this IServiceCollection services, IConfiguration configuration)
    {
        services.Configure<KafkaSettings>(configuration.GetSection(KafkaSettings.SectionName));
        services.AddSingleton<IEventProducer, KafkaEventProducer>();
        return services;
    }

    /// <summary>
    /// Faz o binding das configurações de consumidor (seção "Kafka") e registra
    /// o store de idempotência. Chamado por cada worker antes de registrar seu
    /// BackgroundService.
    /// </summary>
    public static IServiceCollection AddKafkaConsumerSettings(this IServiceCollection services, IConfiguration configuration)
    {
        services.Configure<KafkaConsumerSettings>(configuration.GetSection(KafkaConsumerSettings.SectionName));

        // Idempotência em memória (troque por Redis/DB em produção).
        services.AddSingleton<IIdempotencyStore>(_ => new InMemoryIdempotencyStore());
        return services;
    }
}

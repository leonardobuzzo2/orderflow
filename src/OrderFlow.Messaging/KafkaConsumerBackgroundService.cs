using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace OrderFlow.Messaging;

/// <summary>
/// Base para workers que consomem eventos de um tópico Kafka.
///
/// Cuida de toda a "encanação": conectar, subscrever, laço de consumo,
/// desserializar o JSON, <b>idempotência</b> (não processa a mesma mensagem
/// duas vezes), <b>retry com backoff</b> e, quando esgota as tentativas, envio
/// para um <b>Dead Letter Topic</b> ("{tópico}.DLT") — tudo com commit manual
/// do offset (garantia at-least-once). O worker concreto só informa o tópico e
/// implementa <see cref="HandleAsync"/>.
/// </summary>
/// <typeparam name="T">Tipo do evento consumido.</typeparam>
public abstract class KafkaConsumerBackgroundService<T> : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly KafkaConsumerSettings _settings;
    private readonly IIdempotencyStore _idempotency;
    private readonly ILogger _logger;

    protected KafkaConsumerBackgroundService(
        IOptions<KafkaConsumerSettings> settings,
        IIdempotencyStore idempotency,
        ILoggerFactory loggerFactory)
    {
        _settings = settings.Value;
        _idempotency = idempotency;
        _logger = loggerFactory.CreateLogger(GetType());
    }

    /// <summary>Logger já categorizado com o nome do worker concreto.</summary>
    protected ILogger Logger => _logger;

    /// <summary>Tópico que este worker consome.</summary>
    protected abstract string Topic { get; }

    /// <summary>O que fazer com cada evento recebido.</summary>
    protected abstract Task HandleAsync(T message, CancellationToken cancellationToken);

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Consumer.Consume() é bloqueante, então rodamos o laço em uma thread
        // dedicada para não travar o host.
        return Task.Run(() => ConsumeLoop(stoppingToken), stoppingToken);
    }

    private async Task ConsumeLoop(CancellationToken stoppingToken)
    {
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = _settings.BootstrapServers,
            GroupId = _settings.GroupId,
            AutoOffsetReset = _settings.AutoOffsetReset,

            // Commit manual: só confirmamos o offset DEPOIS de processar.
            // Se o worker cair no meio, a mensagem é reprocessada (não se perde).
            EnableAutoCommit = false
        };

        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();

        // Produtor usado só para mandar mensagens "envenenadas" ao DLT.
        IProducer<string, string>? deadLetterProducer = _settings.EnableDeadLetter
            ? new ProducerBuilder<string, string>(new ProducerConfig
            {
                BootstrapServers = _settings.BootstrapServers,
                Acks = Acks.All,
                EnableIdempotence = true
            }).Build()
            : null;

        consumer.Subscribe(Topic);
        _logger.LogInformation(
            "Consumidor iniciado | tópico={Topic} grupo={GroupId} maxTentativas={Max} dlt={Dlt}",
            Topic, _settings.GroupId, _settings.MaxDeliveryAttempts, _settings.EnableDeadLetter);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                ConsumeResult<string, string>? result = null;
                try
                {
                    result = consumer.Consume(stoppingToken);
                    if (result?.Message is null)
                        continue;

                    var key = result.Message.Key ?? string.Empty;

                    // 1) Idempotência: já processei essa chave? Então pulo.
                    if (key.Length > 0 && _idempotency.IsProcessed(key))
                    {
                        _logger.LogInformation("↩️  Mensagem já processada, pulando | chave={Key}", key);
                        consumer.Commit(result);
                        continue;
                    }

                    // 2) Desserializa o payload.
                    var message = JsonSerializer.Deserialize<T>(result.Message.Value, JsonOptions);
                    if (message is null)
                    {
                        _logger.LogWarning("Payload nulo, ignorando | tópico={Topic}", Topic);
                        consumer.Commit(result);
                        continue;
                    }

                    // 3) Processa com retry/backoff; se esgotar, vai pro DLT.
                    await ProcessWithRetryAsync(message, result, key, deadLetterProducer, stoppingToken);

                    // 4) Deu certo (ou foi para o DLT) -> confirma o offset.
                    consumer.Commit(result);
                }
                catch (ConsumeException ex)
                {
                    _logger.LogError(ex, "Erro ao consumir do tópico {Topic}", Topic);
                }
                catch (JsonException ex)
                {
                    // Payload malformado: loga, pula e segue (não trava a fila).
                    _logger.LogError(ex, "Payload inválido no tópico {Topic}", Topic);
                    if (result is not null)
                        consumer.Commit(result);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Encerramento normal da aplicação.
        }
        finally
        {
            consumer.Close();
            deadLetterProducer?.Flush(TimeSpan.FromSeconds(5));
            deadLetterProducer?.Dispose();
            _logger.LogInformation("Consumidor encerrado | tópico={Topic}", Topic);
        }
    }

    private async Task ProcessWithRetryAsync(
        T message,
        ConsumeResult<string, string> result,
        string key,
        IProducer<string, string>? deadLetterProducer,
        CancellationToken cancellationToken)
    {
        for (var attempt = 1; attempt <= _settings.MaxDeliveryAttempts; attempt++)
        {
            try
            {
                await HandleAsync(message, cancellationToken);

                if (key.Length > 0)
                    _idempotency.MarkProcessed(key);

                return; // sucesso
            }
            catch (OperationCanceledException)
            {
                throw; // app encerrando: deixa propagar
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex,
                    "Falha ao processar (tentativa {Attempt}/{Max}) | tópico={Topic} chave={Key}",
                    attempt, _settings.MaxDeliveryAttempts, Topic, key);

                if (attempt < _settings.MaxDeliveryAttempts)
                {
                    // Backoff crescente entre as tentativas.
                    await Task.Delay(TimeSpan.FromMilliseconds(300 * attempt), cancellationToken);
                }
                else
                {
                    await SendToDeadLetterAsync(result, deadLetterProducer, ex, cancellationToken);
                }
            }
        }
    }

    private async Task SendToDeadLetterAsync(
        ConsumeResult<string, string> result,
        IProducer<string, string>? deadLetterProducer,
        Exception exception,
        CancellationToken cancellationToken)
    {
        if (deadLetterProducer is null)
        {
            _logger.LogError(
                "Tentativas esgotadas e DLT desabilitado — mensagem será descartada | tópico={Topic} chave={Key}",
                Topic, result.Message.Key);
            return;
        }

        var deadLetterTopic = $"{Topic}.DLT";
        var dlqMessage = new Message<string, string>
        {
            Key = result.Message.Key,
            Value = result.Message.Value,
            Headers = new Headers
            {
                { "x-original-topic", Encoding.UTF8.GetBytes(Topic) },
                { "x-exception", Encoding.UTF8.GetBytes(exception.Message) },
                { "x-failed-at", Encoding.UTF8.GetBytes(DateTimeOffset.UtcNow.ToString("o")) }
            }
        };

        await deadLetterProducer.ProduceAsync(deadLetterTopic, dlqMessage, cancellationToken);
        _logger.LogError(
            "☠️  Mensagem enviada para o Dead Letter Topic {Dlt} | chave={Key}",
            deadLetterTopic, result.Message.Key);
    }
}

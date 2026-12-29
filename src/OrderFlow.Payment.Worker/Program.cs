using OrderFlow.Messaging;
using OrderFlow.Payment.Worker;

var builder = Host.CreateApplicationBuilder(args);

// Lê a seção "Kafka" (inclui o GroupId próprio deste worker).
builder.Services.AddKafkaConsumerSettings(builder.Configuration);

// Registra o consumidor como serviço em segundo plano.
builder.Services.AddHostedService<PaymentConsumer>();

var host = builder.Build();
host.Run();

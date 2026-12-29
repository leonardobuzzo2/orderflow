using OrderFlow.Messaging;
using OrderFlow.Notification.Worker;

var builder = Host.CreateApplicationBuilder(args);

// Lê a seção "Kafka" (inclui o GroupId próprio deste worker).
builder.Services.AddKafkaConsumerSettings(builder.Configuration);

// Registra o consumidor como serviço em segundo plano.
builder.Services.AddHostedService<NotificationConsumer>();

var host = builder.Build();
host.Run();

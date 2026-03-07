using Confluent.Kafka;

namespace events
{
    public class KafkaEventsConsumer : BackgroundService
    {
        private readonly ILogger<KafkaEventsConsumer> _logger;
        private readonly string _bootstrapServers;

        public KafkaEventsConsumer(ILogger<KafkaEventsConsumer> logger, IConfiguration config)
        {
            _logger = logger;

            _bootstrapServers = config["KAFKA_BROKERS"]
                                ?? "localhost:9092";
        }

        protected override Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var consumerConfig = new ConsumerConfig
            {
                BootstrapServers = _bootstrapServers,
                GroupId = "events-service",
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = false
            };

            var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();

            consumer.Subscribe(new[]
            {
            "movie-events",
            "user-events",
            "payment-events"
        });

            return Task.Run(() =>
            {
                try
                {
                    while (!stoppingToken.IsCancellationRequested)
                    {
                        var result = consumer.Consume(stoppingToken);

                        _logger.LogInformation(
                            "Kafka event received: topic={Topic} key={Key} value={Value}",
                            result.Topic,
                            result.Message.Key,
                            result.Message.Value
                        );

                        consumer.Commit(result);
                    }
                }
                catch (OperationCanceledException)
                {
                    consumer.Close();
                }

            }, stoppingToken);
        }
    }
}

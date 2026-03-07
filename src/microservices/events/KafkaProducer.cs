using Confluent.Kafka;
using System.Text.Json;

namespace events
{
    public class KafkaProducer
    {
        private readonly IProducer<string, string> _producer;

        public KafkaProducer(IConfiguration config)
        {
            var producerConfig = new ProducerConfig
            {
                BootstrapServers = config["KAFKA_BROKERS"]
            };

            _producer = new ProducerBuilder<string, string>(producerConfig).Build();
        }

        public async Task<DeliveryResult<string, string>> ProduceAsync(string topic, object message)
        {
            var json = JsonSerializer.Serialize(message);

            return await _producer.ProduceAsync(topic, new Message<string, string>
            {
                Key = Guid.NewGuid().ToString(),
                Value = json
            });
        }
    }
}

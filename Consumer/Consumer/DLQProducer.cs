using Confluent.Kafka;
namespace Consumer
{
    public class DlqProducer : IDisposable
    {
        private readonly IProducer<string, string> _producer;
        private readonly string _dlqTopic;

        public DlqProducer(IConfiguration config)
        {
            _dlqTopic = config["KAFKA_DLQ_TOPIC"] ?? "orders.dlq";

            var pc = new ProducerConfig
            {
                BootstrapServers = config["KAFKA_BOOTSTRAP"] ?? "localhost:9092",
                Acks = Acks.All,
                EnableIdempotence = true
            };

            _producer = new ProducerBuilder<string, string>(pc).Build();
        }

        public Task SendAsync(string key, string value)
        {
            return _producer.ProduceAsync(_dlqTopic, new Message<string, string> { Key = key, Value = value });
        }

        public void Dispose()
        {
            _producer.Flush(TimeSpan.FromSeconds(2));
            _producer.Dispose();
        }
    }

}

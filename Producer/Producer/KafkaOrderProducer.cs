using Confluent.Kafka;
using System.Text.Json;

public class KafkaOrderProducer : IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly string _topic;

    public KafkaOrderProducer(IConfiguration config)
    {
        _topic = config["KAFKA_TOPIC"] ?? "orders.events";

        var producerConfig = new ProducerConfig
        {
            BootstrapServers = config["KAFKA_BOOTSTRAP"] ?? "localhost:9092",

            // reliability
            Acks = Acks.All,
            EnableIdempotence = true,

            // retries/backoff
            MessageSendMaxRetries = 5,
            RetryBackoffMs = 200,

            // timeouts
            MessageTimeoutMs = 10000,
            RequestTimeoutMs = 5000,

            // useful logs
            SocketTimeoutMs = 5000,
        };

        _producer = new ProducerBuilder<string, string>(producerConfig)
            .SetErrorHandler((_, e) =>
            {
                Console.WriteLine($"[Producer][Error] {e.Reason}");
            })
            .Build();
    }

    public async Task ProduceAsync(string orderId, object payload)
    {
        var json = JsonSerializer.Serialize(payload, new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase
        });

        try
        {
            var dr = await _producer.ProduceAsync(_topic, new Message<string, string>
            {
                Key = orderId,
                Value = json
            });

            // אם יש לך רצון: לוג קטן
            Console.WriteLine($"[Producer] Sent {orderId} to {dr.TopicPartitionOffset}");
        }
        catch (ProduceException<string, string> ex)
        {
            // כאן אתה מזהה שגיאות ברוקר/רשת וכו'
            Console.WriteLine($"[Producer] Produce failed: {ex.Error.Reason}");
            throw;
        }
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(2));
        _producer.Dispose();
    }
}

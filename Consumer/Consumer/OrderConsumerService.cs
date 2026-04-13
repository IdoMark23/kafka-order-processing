using Confluent.Kafka;
using Consumer.DB;
using Consumer.Shared;
using Microsoft.Extensions.Hosting;
using System.Text.Json;

namespace Consumer
{
    public class OrderConsumerService : BackgroundService
    {
        private readonly IConfiguration _config;
        private readonly OrderStore _store;
        private readonly ConsumedOrderIdsStore _idsStore;
        private readonly DlqProducer _dlq;

        public OrderConsumerService(
            IConfiguration config,
            OrderStore store,
            ConsumedOrderIdsStore idsStore,
            DlqProducer dlq)
        {
            _config = config;
            _store = store;
            _idsStore = idsStore;
            _dlq = dlq;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            // שחרור ה-Thread כדי ששרת ה-Web יוכל לעלות בנפרד
            await Task.Yield();

            var topic = _config["KAFKA_TOPIC"] ?? "orders.events";

            // Retry loop: if Kafka is not ready / connection drops, we retry without killing the app
            while (!stoppingToken.IsCancellationRequested)
            {
                IConsumer<string, string>? consumer = null;

                try
                {
                    var consumerConfig = new ConsumerConfig
                    {
                        BootstrapServers = _config["KAFKA_BOOTSTRAP"] ?? "localhost:9092",
                        GroupId = _config["KAFKA_GROUP_ID"] ?? "order-service-group",

                        EnableAutoCommit = false,
                        AutoOffsetReset = AutoOffsetReset.Earliest,
                        SessionTimeoutMs = 10000,
                    };

                    consumer = new ConsumerBuilder<string, string>(consumerConfig)
                        .SetErrorHandler((_, e) => Console.WriteLine($"[Consumer][Error] {e.Reason}"))
                        .Build();

                    consumer.Subscribe(topic);
                    Console.WriteLine($"[Consumer] Subscribed to {topic}");

                    // Consume loop
                    while (!stoppingToken.IsCancellationRequested)
                    {
                        ConsumeResult<string, string>? cr = null;

                        try
                        {
                            // IMPORTANT: do NOT pass stoppingToken to Consume.
                            // Use a timeout poll so the service stays alive and HTTP host won't shut down.
                            cr = consumer.Consume(TimeSpan.FromSeconds(1));
                            if (cr == null) continue;

                            // 1) Deserialize JSON
                            OrderEvent? evt;
                            try
                            {
                                evt = JsonSerializer.Deserialize<OrderEvent>(cr.Message.Value, new JsonSerializerOptions
                                {
                                    PropertyNameCaseInsensitive = true
                                });
                            }
                            catch (Exception ex)
                            {
                                Console.WriteLine($"[Consumer] JSON deserialize failed, sending to DLQ. {ex.Message}");
                                await _dlq.SendAsync(cr.Message.Key ?? "no-key", cr.Message.Value);
                                consumer.Commit(cr);
                                continue;
                            }

                            // 2) Validate event
                            if (evt == null || evt.Order == null || string.IsNullOrWhiteSpace(evt.Order.OrderId))
                            {
                                Console.WriteLine("[Consumer] Invalid event (missing orderId). Sending to DLQ.");
                                await _dlq.SendAsync(cr.Message.Key ?? "no-key", cr.Message.Value);
                                consumer.Commit(cr);
                                continue;
                            }

                            // 3) Validate eventType
                            if (evt.EventType != "OrderCreated" && evt.EventType != "OrderStatusUpdated")
                            {
                                Console.WriteLine($"[Consumer] Unknown eventType '{evt.EventType}'. Sending to DLQ.");
                                await _dlq.SendAsync(evt.Order.OrderId, cr.Message.Value);
                                consumer.Commit(cr);
                                continue;
                            }

                            // 4) Compute shipping and save order
                            var shipping = Math.Round(evt.Order.TotalAmount * 0.02m, 2);

                            _store.Save(evt.Order.OrderId, new StoredOrder
                            {
                                Order = evt.Order,
                                ShippingCost = shipping
                            });

                            // 5) Track orderId for debug endpoint
                            _idsStore.Add(cr.Topic, evt.Order.OrderId);

                            // 6) Commit only after successful processing
                            consumer.Commit(cr);

                            Console.WriteLine($"[Consumer] Processed {evt.EventType} orderId={evt.Order.OrderId} offset={cr.Offset}");
                        }
                        catch (ConsumeException ex)
                        {
                            Console.WriteLine($"[Consumer] ConsumeException: {ex.Error.Reason}");
                            await Task.Delay(1000);
                            break;
                        }
                        catch (Exception ex)
                        {
                            Console.WriteLine($"[Consumer] Unexpected error: {ex.Message}");

                            if (cr != null)
                            {
                                await _dlq.SendAsync(cr.Message.Key ?? "no-key", cr.Message.Value);
                                consumer.Commit(cr);
                            }
                        }
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[Consumer] Startup failed: {ex.Message}. Retrying in 3s...");
                    await Task.Delay(3000);
                }
                finally
                {
                    try
                    {
                        consumer?.Close();
                        consumer?.Dispose();
                    }
                    catch { }
                }
            }
        }
    }
}

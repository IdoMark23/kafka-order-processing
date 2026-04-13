using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Mvc;
using Confluent.Kafka;
using Producer.LocalDB;
using Producer.Shared;

[ApiController]
[Route("")]
public class OrdersController : ControllerBase
{
    private readonly KafkaOrderProducer _producer;
    private readonly CartOrderStore _store;

    public OrdersController(KafkaOrderProducer producer, CartOrderStore store)
    {
        _producer = producer;
        _store = store;
    }

    [HttpPost("create-order")]
    public async Task<IActionResult> CreateOrder([FromBody] CreateOrderRequest req)
    {
        if (string.IsNullOrWhiteSpace(req.OrderId))
            return BadRequest("orderId is required.");
        if (req.NumberOfItems <= 0)
            return BadRequest("numberOfItems must be greater than 0.");

        var order = BuildOrder(req.OrderId, req.NumberOfItems);

        var evt = new OrderEvent
        {
            EventType = "OrderCreated",
            Order = order
        };

        try
        {
            // 1) First publish to Kafka
            await _producer.ProduceAsync(order.OrderId, evt);

            // 2) Only if publish succeeded, store it locally
            _store.Upsert(order);

            // 3) Return 201
            return Created($"/create-order/{order.OrderId}", new { message = "Order created", order });
        }
        catch (ProduceException<string, string> ex)
        {
            // Log internal details, return generic message to client
            Console.WriteLine($"[Producer] Kafka publish failed (create-order): {ex.Error.Reason}");
            return StatusCode(503, "Kafka is unavailable. Please try again later.");
        }
        catch (KafkaException ex)
        {
            Console.WriteLine($"[Producer] Kafka error (create-order): {ex.Message}");
            return StatusCode(503, "Kafka is unavailable. Please try again later.");
        }
    }

    [HttpPut("update-order")]
    public async Task<IActionResult> UpdateOrder([FromBody] UpdateOrderRequest req)
    {
        if (string.IsNullOrWhiteSpace(req.OrderId))
            return BadRequest("orderId is required.");
        if (string.IsNullOrWhiteSpace(req.Status))
            return BadRequest("status is required.");

        if (!_store.TryGet(req.OrderId, out var existing))
            return NotFound("order not found.");

        // Prepare the updated order (but don't persist until Kafka publish succeeds)
        var updated = existing;
        updated.Status = req.Status;

        var evt = new OrderEvent
        {
            EventType = "OrderStatusUpdated",
            Order = updated,
            NewStatus = req.Status
        };

        try
        {
            // 1) Publish update event first
            await _producer.ProduceAsync(req.OrderId, evt);

            // 2) Only if publish succeeded, persist the update
            _store.Upsert(updated);

            return Ok(new { message = "Order updated", order = updated });
        }
        catch (ProduceException<string, string> ex)
        {
            Console.WriteLine($"[Producer] Kafka publish failed (update-order): {ex.Error.Reason}");
            return StatusCode(503, "Kafka is unavailable. Please try again later.");
        }
        catch (KafkaException ex)
        {
            Console.WriteLine($"[Producer] Kafka error (update-order): {ex.Message}");
            return StatusCode(503, "Kafka is unavailable. Please try again later.");
        }
    }

    private static Order BuildOrder(string orderId, int numberOfItems)
    {
        var rand = new Random();
        var items = new List<OrderItem>();

        for (int i = 0; i < numberOfItems; i++)
        {
            items.Add(new OrderItem
            {
                ItemId = $"ITEM-{Guid.NewGuid():N}".Substring(0, 8),
                Quantity = rand.Next(1, 5),
                Price = Math.Round((decimal)(rand.NextDouble() * 90 + 10), 2)
            });
        }

        decimal total = items.Sum(i => i.Price * i.Quantity);

        return new Order
        {
            OrderId = orderId,
            CustomerId = $"CUST-{Guid.NewGuid():N}".Substring(0, 6),
            OrderDate = DateTime.UtcNow,
            Items = items,
            TotalAmount = Math.Round(total, 2),
            Currency = "USD",
            Status = "new"
        };
    }
}

public class CreateOrderRequest
{
    public string OrderId { get; set; } = "";
    public int NumberOfItems { get; set; }
}

public class UpdateOrderRequest
{
    public string OrderId { get; set; } = "";
    public string Status { get; set; } = "";
}

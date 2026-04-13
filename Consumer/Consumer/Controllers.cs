using Consumer.DB;
using Microsoft.AspNetCore.Mvc;

[ApiController]
[Route("")]
public class OrderDetailsController : ControllerBase
{
    private readonly OrderStore _store;

    public OrderDetailsController(OrderStore store) => _store = store;

    [HttpGet("order-details/{orderId}")]
    public IActionResult GetOrder(string orderId)
    {
        if (string.IsNullOrWhiteSpace(orderId))
            return BadRequest("orderId is required.");

        if (_store.TryGet(orderId, out var stored))
        {
            return Ok(new
            {
                order = stored.Order,
                shippingCost = stored.ShippingCost
            });
        }

        return NotFound("order not found.");
    }
}

[ApiController]
[Route("")]
public class TopicDebugController : ControllerBase
{
    private readonly ConsumedOrderIdsStore _ids;

    public TopicDebugController(ConsumedOrderIdsStore ids) => _ids = ids;

    [HttpGet("getAllOrderIdsFromTopic/{topic}")]
    public IActionResult GetAll(string topic)
    {
        if (string.IsNullOrWhiteSpace(topic))
            return BadRequest("topic is required.");

        var all = _ids.GetAll(topic).ToList();
        return Ok(new { topic, count = all.Count, orderIds = all });
    }
}

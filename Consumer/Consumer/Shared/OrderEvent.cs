namespace Consumer.Shared
{
    public class OrderEvent
    {
        public string EventType { get; set; } = "";
        public Order Order { get; set; } = new();
        public string? NewStatus { get; set; }
    }

}

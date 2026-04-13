using Consumer.Shared;
using System.Collections.Concurrent;

namespace Consumer.DB
{
    public class OrderStore
    {
        private readonly ConcurrentDictionary<string, StoredOrder> _orders = new();

        public void Save(string orderId, StoredOrder value) => _orders[orderId] = value;

        public bool TryGet(string orderId, out StoredOrder value) => _orders.TryGetValue(orderId, out value!);
    }

    public class StoredOrder
    {
        public Order Order { get; set; } = default!;
        public decimal ShippingCost { get; set; }
    }

    // בשביל getAllOrderIdsFromTopic(topic)
    public class ConsumedOrderIdsStore
    {
        // משתמשים ב-Dictionary פנימי כדי להבטיח שכל ID יופיע רק פעם אחת
        private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, byte>> _byTopic = new();

        public void Add(string topic, string orderId)
        {
            // מוצאים או יוצרים את המילון עבור ה-Topic הספציפי
            var idsInTopic = _byTopic.GetOrAdd(topic, _ => new ConcurrentDictionary<string, byte>());

            // מוסיפים את ה-ID. אם הוא כבר קיים, ה-Dictionary פשוט לא יעשה כלום
            idsInTopic.TryAdd(orderId, 0);
        }

        public IEnumerable<string> GetAll(string topic)
        {
            return _byTopic.TryGetValue(topic, out var idsInTopic)
                ? idsInTopic.Keys
                : Enumerable.Empty<string>();
        }
    }

}

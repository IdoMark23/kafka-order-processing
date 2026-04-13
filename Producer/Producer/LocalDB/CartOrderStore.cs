using System.Collections.Concurrent;
using Producer.Shared;

namespace Producer.LocalDB
{
    public class CartOrderStore
    {
        private readonly ConcurrentDictionary<string, Order> _orders = new();//safe for multi threading 

        public bool TryGet(string id, out Order order) => _orders.TryGetValue(id, out order!);

        public void Upsert(Order order) => _orders[order.OrderId] = order;//update or insert if not exist
    }

}

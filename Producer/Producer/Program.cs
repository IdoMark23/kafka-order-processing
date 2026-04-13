using Producer.LocalDB;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddControllers();

builder.Services.AddSingleton<CartOrderStore>();
builder.Services.AddSingleton<KafkaOrderProducer>();

var app = builder.Build();
app.MapControllers();
app.Run();

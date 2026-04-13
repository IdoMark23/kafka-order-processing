using Consumer;
using Consumer.DB;
using Microsoft.Extensions.Hosting;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddControllers();

builder.Services.AddSingleton<OrderStore>();
builder.Services.AddSingleton<ConsumedOrderIdsStore>();

builder.Services.AddSingleton<DlqProducer>();
builder.Services.AddHostedService<OrderConsumerService>();

builder.Services.Configure<HostOptions>(options =>
{
    options.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.Ignore;
});

var app = builder.Build();
app.MapControllers();
app.Run();

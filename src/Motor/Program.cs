using Amazon.Runtime;
using Amazon.SQS;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Motor;
using Npgsql;

var builder = Host.CreateApplicationBuilder(args);

static int EnvInt(string name, int fallback) =>
    int.TryParse(Environment.GetEnvironmentVariable(name), out var v) ? v : fallback;

var dsn = Environment.GetEnvironmentVariable("PGDSN")
          ?? "postgresql://motor:motor@postgres:5432/motor";
var endpoint = Environment.GetEnvironmentVariable("AWS_ENDPOINT_URL") ?? "http://ministack:4566";

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(dsn));
builder.Services.AddSingleton<IAmazonSQS>(_ =>
{
    var cfg = new AmazonSQSConfig { ServiceURL = endpoint };
    return new AmazonSQSClient(new BasicAWSCredentials(
        Environment.GetEnvironmentVariable("AWS_ACCESS_KEY_ID") ?? "test",
        Environment.GetEnvironmentVariable("AWS_SECRET_ACCESS_KEY") ?? "test"), cfg);
});
builder.Services.AddSingleton<CatalogStore>();
builder.Services.AddSingleton<OutboxStore>();

// um único serviço: as duas lanes no mesmo processo, cada uma com seu loop e seu canal
builder.Services.AddHostedService(sp => new LaneConsumer(
    "online", "ingest.online",
    EnvInt("ONLINE_PROCESSORS", 4), EnvInt("CHANNEL_CAPACITY_ONLINE", 256),
    sp.GetRequiredService<NpgsqlDataSource>(), sp.GetRequiredService<CatalogStore>(),
    sp.GetRequiredService<OutboxStore>(), sp.GetRequiredService<IAmazonSQS>(),
    sp.GetRequiredService<ILogger<LaneConsumer>>()));

builder.Services.AddHostedService(sp => new LaneConsumer(
    "batch", "ingest.batch",
    EnvInt("BATCH_PROCESSORS", 2), EnvInt("CHANNEL_CAPACITY_BATCH", 128),
    sp.GetRequiredService<NpgsqlDataSource>(), sp.GetRequiredService<CatalogStore>(),
    sp.GetRequiredService<OutboxStore>(), sp.GetRequiredService<IAmazonSQS>(),
    sp.GetRequiredService<ILogger<LaneConsumer>>()));

builder.Services.AddHostedService<CatalogLoader>();
builder.Services.AddHostedService<Relay>();

var app = builder.Build();

Metrics.StartHttp(EnvInt("METRICS_PORT", 9464), app.Services.GetRequiredService<ILogger<Program>>());

await app.RunAsync();

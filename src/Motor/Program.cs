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

var dsnRaw = Environment.GetEnvironmentVariable("PGDSN")
          ?? "postgresql://motor:motor@postgres:5432/motor";

// Npgsql não aceita URI: normaliza postgresql://user:pass@host:port/db para key=value
static string NormalizeDsn(string s)
{
    if (!s.Contains("://", StringComparison.Ordinal)) return s;
    var u = new Uri(s);
    var cred = u.UserInfo.Split(':', 2);
    return new NpgsqlConnectionStringBuilder
    {
        Host = u.Host,
        Port = u.IsDefaultPort ? 5432 : u.Port,
        Database = u.AbsolutePath.Trim('/'),
        Username = Uri.UnescapeDataString(cred[0]),
        Password = cred.Length > 1 ? Uri.UnescapeDataString(cred[1]) : string.Empty,
    }.ConnectionString;
}

var dsn = NormalizeDsn(dsnRaw);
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

// AddHostedService deduplica por tipo: registrar duas instâncias do mesmo tipo
// (LaneConsumer) faria a segunda ser ignorada. Singleton de IHostedService preserva as duas.
builder.Services.AddSingleton<IHostedService>(sp => new LaneConsumer(
    "online", "ingest.online",
    EnvInt("ONLINE_PROCESSORS", 4), EnvInt("CHANNEL_CAPACITY_ONLINE", 256),
    sp.GetRequiredService<NpgsqlDataSource>(), sp.GetRequiredService<CatalogStore>(),
    sp.GetRequiredService<OutboxStore>(), sp.GetRequiredService<IAmazonSQS>(),
    sp.GetRequiredService<ILogger<LaneConsumer>>()));

builder.Services.AddSingleton<IHostedService>(sp => new LaneConsumer(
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

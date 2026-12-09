using Amazon.Runtime;
using Amazon.SQS;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Workers;

var builder = Host.CreateApplicationBuilder(args);

static string? Env(string name) => Environment.GetEnvironmentVariable(name);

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

var dsn = NormalizeDsn(Env("PGDSN") ?? "postgresql://motor:motor@postgres:5432/motor");
var endpoint = Env("AWS_ENDPOINT_URL") ?? "http://ministack:4566";

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(dsn));
builder.Services.AddSingleton<IAmazonSQS>(_ => new AmazonSQSClient(
    new BasicAWSCredentials(Env("AWS_ACCESS_KEY_ID") ?? "test", Env("AWS_SECRET_ACCESS_KEY") ?? "test"),
    new AmazonSQSConfig { ServiceURL = endpoint }));
builder.Services.AddSingleton<Store>();

// WORKER_HANDLERS="map_layout,enrich_lookup" | "*" para todos os 5
var configured = Env("WORKER_HANDLERS") ?? "*";
var handlers = configured.Trim() == "*"
    ? HandlerRegistry.Names.ToList()
    : configured.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).ToList();

var lanes = (Env("WORKER_LANES") ?? "online,batch")
    .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

foreach (var h in handlers)
{
    foreach (var lane in lanes)
    {
        var handler = h;
        var laneCopy = lane;
        builder.Services.AddSingleton<IHostedService>(sp => new HandlerConsumer(
            handler, laneCopy, $"treatment.{handler}.{laneCopy}",
            sp.GetRequiredService<IAmazonSQS>(), sp.GetRequiredService<Store>(),
            sp.GetRequiredService<ILogger<HandlerConsumer>>()));
    }
}

var app = builder.Build();
Metrics.StartHttp(int.TryParse(Env("METRICS_PORT"), out var p) ? p : 9464,
    app.Services.GetRequiredService<ILogger<Program>>());

var log = app.Services.GetRequiredService<ILogger<Program>>();
log.LogInformation("workers: handlers=[{Handlers}] lanes=[{Lanes}]", string.Join(",", handlers), string.Join(",", lanes));

await app.RunAsync();

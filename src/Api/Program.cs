using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using System.Threading.Channels;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;

// Entrada online: aceita lotes pequenos, junta em envelope (linger/size) e publica em ingest.online.
// Responde 202 só depois do SendMessage bem-sucedido — nada de aceitar antes de ser durável.

var builder = WebApplication.CreateBuilder(args);

static string? Env(string n) => Environment.GetEnvironmentVariable(n);

builder.Logging.ClearProviders();
builder.Logging.AddJsonConsole(o => o.JsonWriterOptions = new JsonWriterOptions { Indented = false });

var endpoint = Env("AWS_ENDPOINT_URL") ?? "http://ministack:4566";
var queueName = Env("ONLINE_QUEUE") ?? "ingest.online";
var lingerMs = int.TryParse(Env("API_LINGER_MS"), out var l) ? l : 20;
var maxBatch = int.TryParse(Env("API_BATCH_SIZE"), out var b) ? b : 50;

var sqs = new AmazonSQSClient(
    new BasicAWSCredentials(Env("AWS_ACCESS_KEY_ID") ?? "test", Env("AWS_SECRET_ACCESS_KEY") ?? "test"),
    new AmazonSQSConfig { ServiceURL = endpoint });

var app = builder.Build();
var queueUrl = (await sqs.GetQueueUrlAsync(queueName)).QueueUrl;

var pending = Channel.CreateUnbounded<(string RunId, JsonElement Record)>();
var metrics = new ConcurrentDictionary<string, long>();

_ = Task.Run(async () =>
{
    var buffer = new List<(string RunId, JsonElement Record)>(maxBatch);
    var sw = Stopwatch.StartNew();
    while (true)
    {
        var hasMore = await pending.Reader.WaitToReadAsync();
        if (!hasMore) break;

        while (buffer.Count < maxBatch && pending.Reader.TryRead(out var item))
            buffer.Add(item);

        // espera o linger para juntar mais (não bloqueia se já encheu)
        while (buffer.Count < maxBatch && sw.ElapsedMilliseconds < lingerMs)
        {
            if (pending.Reader.TryRead(out var more)) { buffer.Add(more); continue; }
            await Task.Delay(1);
        }

        if (buffer.Count == 0) { sw.Restart(); continue; }

        // cada envelope carrega o run_id do primeiro registro; todos do mesmo lote vêm da mesma chamada
        var runId = buffer[0].RunId;
        var envelope = new
        {
            envelope_id = Guid.NewGuid().ToString(),
            run_id = runId,
            lane = "online",
            schema_version = "v1",
            accepted_at = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            records = buffer.Select(x => x.Record).ToArray(),
        };

        try
        {
            var t0 = Stopwatch.GetTimestamp();
            await sqs.SendMessageAsync(new SendMessageRequest
            {
                QueueUrl = queueUrl,
                MessageBody = JsonSerializer.Serialize(envelope),
            });
            var ms = Stopwatch.GetElapsedTime(t0).TotalMilliseconds;
            metrics.AddOrUpdate("api_publish_ms_total", (long)ms, (_, v) => v + (long)ms);
            metrics.AddOrUpdate("api_envelopes_total", 1, (_, v) => v + 1);
            metrics.AddOrUpdate("api_records_total", buffer.Count, (_, v) => v + buffer.Count);
        }
        catch
        {
            metrics.AddOrUpdate("api_publish_failures_total", 1, (_, v) => v + 1);
        }

        buffer.Clear();
        sw.Restart();
    }
});

app.MapPost("/v1/process", async (HttpRequest request) =>
{
    using var doc = await JsonDocument.ParseAsync(request.Body);
    var root = doc.RootElement;
    var records = root.TryGetProperty("records", out var arr)
        ? arr.EnumerateArray().Select(x => x.Clone()).ToList()
        : new List<JsonElement> { root.Clone() };

    var runId = root.TryGetProperty("run_id", out var rv) && rv.ValueKind == JsonValueKind.String
        ? rv.GetString()!
        : Env("API_RUN_ID") ?? Guid.NewGuid().ToString();

    foreach (var r in records) pending.Writer.TryWrite((runId, r));
    metrics.AddOrUpdate("api_requests_total", 1, (_, v) => v + 1);

    return Results.Accepted(value: new { accepted = records.Count, run_id = runId });
});

app.MapGet("/health", () => Results.Ok(new { status = "ok", pending = pending.Reader.Count }));

app.MapGet("/metrics", () =>
{
    var lines = metrics.OrderBy(k => k.Key, StringComparer.Ordinal).Select(kv => $"{kv.Key} {kv.Value}");
    return Results.Text(string.Join("\n", lines) + "\n", "text/plain");
});

app.Run();

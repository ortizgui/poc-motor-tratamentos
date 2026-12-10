using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;

// Entrada online: 1 evento = 1 mensagem SQS = 1 envelope de 1 registro.
// Sem microbatch, sem linger: o evento não espera vizinho e o 202 só sai depois
// de a publicação ser confirmada pelo SQS. Envelopar é estratégia da lane batch.

var builder = WebApplication.CreateBuilder(args);

static string? Env(string n) => Environment.GetEnvironmentVariable(n);

builder.Logging.ClearProviders();
builder.Logging.AddJsonConsole(o => new JsonWriterOptions { Indented = false });

var endpoint = Env("AWS_ENDPOINT_URL") ?? "http://ministack:4566";
var queueName = Env("ONLINE_QUEUE") ?? "ingest.online";

var sqs = new AmazonSQSClient(
    new BasicAWSCredentials(Env("AWS_ACCESS_KEY_ID") ?? "test", Env("AWS_SECRET_ACCESS_KEY") ?? "test"),
    new AmazonSQSConfig { ServiceURL = endpoint });

var app = builder.Build();
var queueUrl = (await sqs.GetQueueUrlAsync(queueName)).QueueUrl;
var metrics = new ConcurrentDictionary<string, long>();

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

    if (records.Count == 0) return Results.Accepted(value: new { accepted = 0, run_id = runId });

    var acceptedAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
    var failed = new List<string>();
    var sw = Stopwatch.StartNew();

    // SendMessageBatch só para amortizar o round-trip HTTP: cada entry continua sendo
    // UMA mensagem com UM registro. Falha parcial não vira 202.
    foreach (var chunk in records.Chunk(10))
    {
        var entries = new List<SendMessageBatchRequestEntry>(chunk.Length);
        var ids = new List<string>(chunk.Length);
        foreach (var r in chunk)
        {
            var eventId = r.TryGetProperty("event_id", out var e) ? e.GetString() ?? "" : "";
            var envelope = new
            {
                envelope_id = Guid.NewGuid().ToString(),
                run_id = runId,
                lane = "online",
                schema_version = "v1",
                accepted_at = acceptedAt,
                records = new[] { r },
            };
            entries.Add(new SendMessageBatchRequestEntry(eventId, JsonSerializer.Serialize(envelope)));
            ids.Add(eventId);
        }

        try
        {
            var resp = await sqs.SendMessageBatchAsync(new SendMessageBatchRequest
            {
                QueueUrl = queueUrl,
                Entries = entries,
            });
            if (resp.Failed is { Count: > 0 })
                failed.AddRange(resp.Failed.Select(f => f.Id));
        }
        catch (Exception ex)
        {
            app.Logger.LogError(ex, "publicacao online falhou para {N} registros", chunk.Length);
            failed.AddRange(ids);
        }
    }

    metrics.AddOrUpdate("api_requests_total", 1, (_, v) => v + 1);
    metrics.AddOrUpdate("api_records_total", records.Count - failed.Count, (_, v) => v + records.Count - failed.Count);
    metrics.AddOrUpdate("api_publish_ms_total", (long)sw.Elapsed.TotalMilliseconds, (_, v) => v + (long)sw.Elapsed.TotalMilliseconds);
    metrics.AddOrUpdate("api_failed_records_total", failed.Count, (_, v) => v + failed.Count);

    if (failed.Count > 0)
        return Results.Json(new { accepted = records.Count - failed.Count, failed, run_id = runId },
            statusCode: StatusCodes.Status503ServiceUnavailable);

    return Results.Accepted(value: new { accepted = records.Count, run_id = runId });
});

app.MapGet("/health", () => Results.Ok(new { status = "ok", pending = 0 }));

app.MapGet("/metrics", () =>
{
    var lines = metrics.OrderBy(k => k.Key, StringComparer.Ordinal).Select(kv => $"{kv.Key} {kv.Value}");
    return Results.Text(string.Join("\n", lines) + "\n", "text/plain");
});

app.Run();

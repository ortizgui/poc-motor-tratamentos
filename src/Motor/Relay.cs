using Amazon.SQS;
using Amazon.SQS.Model;
using Npgsql;

namespace Motor;

/// <summary>
/// Publica o outbox por lane, com FOR UPDATE SKIP LOCKED e lotes de até 10 por fila.
/// Duplicata é esperada (at-least-once); o worker absorve.
/// </summary>
public sealed class Relay(
    NpgsqlDataSource db, OutboxStore outbox, IAmazonSQS sqs, ILogger<Relay> log) : BackgroundService
{
    private static readonly string[] Lanes = ["online", "batch"];

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        await Task.WhenAll(Lanes.Select(l => Task.Run(() => LoopAsync(l, ct), ct)));
    }

    private async Task LoopAsync(string lane, CancellationToken ct)
    {
        var queueUrls = new Dictionary<string, string>(StringComparer.Ordinal);
        while (!ct.IsCancellationRequested)
        {
            var published = 0;
            try
            {
                await using var conn = await db.OpenConnectionAsync(ct);
                var pending = await outbox.ClaimAsync(conn, lane, 200, ct);

                foreach (var group in pending.GroupBy(p => p.QueueName))
                {
                    if (!queueUrls.TryGetValue(group.Key, out var url))
                    {
                        url = (await sqs.GetQueueUrlAsync(group.Key, ct)).QueueUrl;
                        queueUrls[group.Key] = url;
                    }

                    foreach (var batch in group.Chunk(10))
                    {
                        var request = new SendMessageBatchRequest
                        {
                            QueueUrl = url,
                            Entries = batch.Select(p => new SendMessageBatchRequestEntry(p.Id.ToString(), p.Payload)).ToList(),
                        };
                        var resp = await sqs.SendMessageBatchAsync(request, ct);

                        var okIds = batch.Select(p => p.Id).ToList();
                        if (resp.Failed is { Count: > 0 })
                        {
                            var failed = resp.Failed.Select(f => long.Parse(f.Id)).ToHashSet();
                            okIds = okIds.Where(id => !failed.Contains(id)).ToList();
                            await outbox.MarkFailedAsync(conn, batch.Select(p => p.Id).Where(failed.Contains),
                                resp.Failed[0].Message ?? "batch item failed", ct);
                            Metrics.Inc("relay_failed_total", lane, by: failed.Count);
                        }

                        await outbox.MarkPublishedAsync(conn, okIds, ct);
                        published += okIds.Count;
                        Metrics.Inc("relay_published_total", lane, by: okIds.Count);
                    }
                }
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                log.LogWarning(ex, "relay lane {Lane}: erro no ciclo", lane);
                Metrics.Inc("relay_errors_total", lane);
                await Task.Delay(500, ct);
            }

            // online é sensível a latência: um evento sozinho no outbox não pode esperar
            // 100 ms de poll. batch não tem prazo por registro e pode dormir mais.
            if (published == 0) await Task.Delay(lane == "online" ? 10 : 100, ct);
        }
    }
}

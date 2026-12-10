using System.Text.Json;
using System.Threading.Channels;
using Amazon.SQS;
using Amazon.SQS.Model;
using Npgsql;

namespace Motor;

/// <summary>
/// Um loop de long polling por lane + canal limitado + N processadores.
/// As duas lanes usam a MESMA função de classificação (Classifier.Classify).
/// </summary>
public sealed class LaneConsumer(
    string lane,
    string queueName,
    int processors,
    int channelCapacity,
    NpgsqlDataSource db,
    CatalogStore catalog,
    OutboxStore outbox,
    IAmazonSQS sqs,
    ILogger<LaneConsumer> log) : BackgroundService
{
    private readonly Channel<Message> _channel = Channel.CreateBounded<Message>(
        new BoundedChannelOptions(channelCapacity) { FullMode = BoundedChannelFullMode.Wait });

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        log.LogInformation("lane {Lane} queue={Queue} processors={N} capacity={Cap}",
            lane, queueName, processors, channelCapacity);

        var queueUrl = await ResolveQueueAsync(ct);

        // não consumir antes do catálogo: sem snapshot, todo registro cairia em unrouted
        while (catalog.Current.Version < 0 && !ct.IsCancellationRequested)
            await Task.Delay(200, ct);

        log.LogInformation("lane {Lane}: long polling ativo em {QueueUrl} (catalogo v{Version})",
            lane, queueUrl, catalog.Current.Version);
        var receiver = Task.Run(() => ReceiveLoopAsync(queueUrl, ct), ct);
        var workers = Enumerable.Range(0, processors)
            .Select(i => Task.Run(() => ProcessLoopAsync(queueUrl, i, ct), ct))
            .ToArray();

        await Task.WhenAll([receiver, .. workers]);
    }

    private async Task<string> ResolveQueueAsync(CancellationToken ct)
    {
        var resp = await sqs.GetQueueUrlAsync(queueName, ct);
        return resp.QueueUrl;
    }

    private async Task ReceiveLoopAsync(string queueUrl, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var resp = await sqs.ReceiveMessageAsync(new ReceiveMessageRequest
                {
                    QueueUrl = queueUrl,
                    MaxNumberOfMessages = 10,
                    WaitTimeSeconds = 20,
                    MessageAttributeNames = new List<string> { "All" },
                }, ct);

                var messages = resp.Messages ?? new List<Message>();
                foreach (var msg in messages)
                    await _channel.Writer.WriteAsync(msg, ct);

                if (messages.Count > 0)
                {
                    Metrics.Inc("motor_received_total", lane, by: messages.Count);
                    log.LogDebug("lane {Lane}: recebeu {N} mensagens", lane, messages.Count);
                }
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                log.LogWarning(ex, "lane {Lane}: falha no receive", lane);
                Metrics.Inc("motor_receive_errors_total", lane);
                await Task.Delay(500, ct);
            }
        }
    }

    private async Task ProcessLoopAsync(string queueUrl, int workerId, CancellationToken ct)
    {
        await foreach (var msg in _channel.Reader.ReadAllAsync(ct))
        {
            var sw = System.Diagnostics.Stopwatch.StartNew();
            try
            {
                var envelope = Envelope.Parse(msg.Body);
                var snapshot = catalog.Current;

                var classified = new List<(JsonElement Record, TreatmentDef Treatment)>();
                var unrouted = 0;
                foreach (var record in envelope.Records)
                {
                    var t = Classifier.Classify(snapshot, record, envelope.Lane);
                    if (t is null) { unrouted++; continue; }
                    classified.Add((record, t));
                }

                await using var conn = await db.OpenConnectionAsync(ct);
                await using (var tx = await conn.BeginTransactionAsync(ct))
                {
                    await outbox.PersistDecisionsAsync(conn, tx, envelope, classified, snapshot.Version, ct);
                    await tx.CommitAsync(ct);
                }

                Metrics.Inc("motor_classified_total", lane, by: classified.Count);
                if (unrouted > 0) Metrics.Inc("motor_unrouted_total", lane, by: unrouted);
                Metrics.Inc("motor_envelopes_total", lane);

                await sqs.DeleteMessageAsync(queueUrl, msg.ReceiptHandle, ct);
                sw.Stop();
                log.LogDebug("lane {Lane} w{Worker} envelope {Env} records={N} unrouted={U} {Ms}ms",
                    lane, workerId, envelope.EnvelopeId, classified.Count, unrouted, sw.ElapsedMilliseconds);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                // não deleta: a mensagem volta após VisibilityTimeout; redrive cuida do resto
                Metrics.Inc("motor_failed_total", lane);
                log.LogError(ex, "lane {Lane} w{Worker}: envelope falhou (será reentregue)", lane, workerId);
            }
        }
    }
}

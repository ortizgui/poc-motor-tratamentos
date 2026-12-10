using System.Threading.Channels;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.Hosting;

namespace Workers;

/// <summary>
/// Um consumidor por (handler, lane). O handler é puro; o efeito é aplicado pelo Store
/// em uma única transação com o inbox.
/// </summary>
public sealed class HandlerConsumer(
    string handlerName, string lane, string queueName,
    IAmazonSQS sqs, Store store, ILogger<HandlerConsumer> log) : BackgroundService
{
    private readonly Channel<Message> _channel = Channel.CreateBounded<Message>(
        new BoundedChannelOptions(64) { FullMode = BoundedChannelFullMode.Wait });

    // batch não tem SLA por registro: acumular envelopes amortiza commit/fsync.
    // online tem SLA e mensagem unitária: nunca acumula.
    private readonly int _maxRecords = int.TryParse(Environment.GetEnvironmentVariable("WORKER_BATCH_RECORDS"), out var v)
        ? v : (lane == "batch" ? 1000 : 1);
    private readonly int _lingerMs = int.TryParse(Environment.GetEnvironmentVariable("WORKER_BATCH_LINGER_MS"), out var l)
        ? l : (lane == "batch" ? 25 : 0);

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        // descobre a fila pelo ListQueues (evita depender do tipo de exceção do SDK para fila ausente)
        var list = await sqs.ListQueuesAsync(new Amazon.SQS.Model.ListQueuesRequest
        {
            QueueNamePrefix = "treatment.",
        }, ct);

        string? queueUrl = null;
        foreach (var url in list.QueueUrls ?? new List<string>())
        {
            if (Uri.UnescapeDataString(url.Split('/').Last()) == queueName)
            {
                queueUrl = url;
                break;
            }
        }

        if (queueUrl is null)
        {
            // handler batch-only (ex.: aggregate_window) não tem fila na lane online
            log.LogInformation("{Handler}/{Lane}: fila {Queue} não existe — lane ignorada",
                handlerName, lane, queueName);
            return;
        }

        log.LogInformation("{Handler}/{Lane}: consumindo {Queue}", handlerName, lane, queueUrl);

        await Task.WhenAll(
            Task.Run(() => ReceiveLoop(queueUrl, ct), ct),
            Task.Run(() => ProcessLoop(queueUrl, ct), ct));
    }

    private async Task ReceiveLoop(string queueUrl, CancellationToken ct)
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
                }, ct);

                foreach (var msg in resp.Messages ?? new List<Message>())
                    await _channel.Writer.WriteAsync(msg, ct);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                log.LogWarning(ex, "{Handler}/{Lane}: receive falhou", handlerName, lane);
                await Task.Delay(500, ct);
            }
        }
    }

    private async Task ProcessLoop(string queueUrl, CancellationToken ct)
    {
        var handler = HandlerRegistry.Get(handlerName);
        if (handler is null)
        {
            log.LogError("handler desconhecido: {Handler}", handlerName);
            return;
        }

        await foreach (var first in _channel.Reader.ReadAllAsync(ct))
        {
            var msgs = new List<Message> { first };
            var envs = new List<(EnvelopeMessage Env, IReadOnlyList<Outcome> Outs)>();
            var records = 0;

            void Add(Message m)
            {
                var env = EnvelopeMessage.Parse(m.Body);
                envs.Add((env, env.Records.Select(r => handler.Evaluate(r, lane)).ToList()));
                records += env.Records.Count;
            }

            try
            {
                Add(first);
                var sw = System.Diagnostics.Stopwatch.StartNew();
                while (records < _maxRecords)
                {
                    if (_channel.Reader.TryRead(out var more)) { msgs.Add(more); Add(more); continue; }
                    if (_lingerMs > 0 && sw.ElapsedMilliseconds < _lingerMs) { await Task.Delay(2, ct); continue; }
                    break;
                }

                var inserted = 0; var duplicated = 0; var recIns = 0; var recUpd = 0;
                foreach (var g in envs.GroupBy(x => (x.Env.RunId, x.Env.TreatmentCode, x.Env.TreatmentVersion, x.Env.Lane)))
                {
                    var part = g.Select(x => (x.Env, x.Outs)).ToList();
                    var r = await store.WriteAsync(part, handlerName, ct);
                    inserted += r.inserted; duplicated += r.duplicated;
                    recIns += r.recordIns; recUpd += r.recordUpd;
                }

                foreach (var m in msgs)
                    await sqs.DeleteMessageAsync(queueUrl, m.ReceiptHandle, ct);

                if (duplicated > 0) Metrics.Inc("worker_duplicates_total", lane, handlerName, duplicated);
                Metrics.Inc("worker_record_inserted_total", lane, handlerName, recIns);
                Metrics.Inc("worker_record_updated_total", lane, handlerName, recUpd);
                log.LogDebug("{Handler}/{Lane}: {New} novos, {Dup} duplicados, {Ins} inserts {Upd} updates, {N} msgs",
                    handlerName, lane, inserted, duplicated, recIns, recUpd, msgs.Count);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                Metrics.Inc("worker_failures_total", lane, handlerName);
                log.LogError(ex, "{Handler}/{Lane}: lote de {N} envelopes falhou (volta após visibility)",
                    handlerName, lane, msgs.Count);
                await Task.Delay(250, ct);
            }
        }
    }
}

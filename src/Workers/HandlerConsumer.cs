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

        await foreach (var msg in _channel.Reader.ReadAllAsync(ct))
        {
            try
            {
                var envelope = EnvelopeMessage.Parse(msg.Body);
                var outcomes = envelope.Records.Select(r => handler.Evaluate(r, lane)).ToList();
                var (inserted, duplicated) = await store.WriteAsync(envelope, handlerName, outcomes, ct);

                await sqs.DeleteMessageAsync(queueUrl, msg.ReceiptHandle, ct);
                if (duplicated > 0) Metrics.Inc("worker_duplicates_total", lane, handlerName, duplicated);
                log.LogDebug("{Handler}/{Lane}: {New} novos, {Dup} duplicados", handlerName, lane, inserted, duplicated);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                Metrics.Inc("worker_failures_total", lane, handlerName);
                log.LogError(ex, "{Handler}/{Lane}: envelope falhou (volta após visibility)", handlerName, lane);
                await Task.Delay(250, ct);
            }
        }
    }
}

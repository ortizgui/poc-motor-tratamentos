using System.Collections.Concurrent;
using System.Net;
using System.Text;

namespace Motor;

/// <summary>Contadores mínimos em formato Prometheus, sem dependência externa.</summary>
public static class Metrics
{
    private static readonly ConcurrentDictionary<string, long> Counters = new();

    public static void Inc(string name, string lane = "", string handler = "", long by = 1)
        => Counters.AddOrUpdate(Key(name, lane, handler), by, (_, v) => v + by);

    private static string Key(string name, string lane, string handler)
    {
        var labels = new List<string>();
        if (!string.IsNullOrEmpty(lane)) labels.Add($"lane=\"{lane}\"");
        if (!string.IsNullOrEmpty(handler)) labels.Add($"handler=\"{handler}\"");
        return labels.Count == 0 ? name : $"{name}{{{string.Join(",", labels)}}}";
    }

    public static string Render()
    {
        var sb = new StringBuilder();
        foreach (var kv in Counters.OrderBy(k => k.Key, StringComparer.Ordinal))
            sb.Append(kv.Key).Append(' ').Append(kv.Value).Append('\n');
        return sb.ToString();
    }

    public static void StartHttp(int port, ILogger log)
    {
        var listener = new HttpListener();
        listener.Prefixes.Add($"http://+:{port}/");
        try { listener.Start(); }
        catch (Exception ex) { log.LogWarning(ex, "metrics: nao foi possivel abrir :{Port}", port); return; }

        _ = Task.Run(async () =>
        {
            while (true)
            {
                var ctx = await listener.GetContextAsync();
                if (ctx.Request.Url?.AbsolutePath == "/metrics")
                {
                    var bytes = Encoding.UTF8.GetBytes(Render());
                    ctx.Response.ContentType = "text/plain; version=0.0.4";
                    await ctx.Response.OutputStream.WriteAsync(bytes);
                }
                else
                {
                    ctx.Response.StatusCode = 404;
                    var bytes = Encoding.UTF8.GetBytes("use /metrics");
                    await ctx.Response.OutputStream.WriteAsync(bytes);
                }
                ctx.Response.Close();
            }
        });
        log.LogInformation("metrics em :{Port}/metrics", port);
    }
}

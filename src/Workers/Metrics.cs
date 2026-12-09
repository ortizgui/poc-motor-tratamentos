using System.Collections.Concurrent;
using System.Net;
using System.Text;

namespace Workers;

public static class Metrics
{
    private static readonly ConcurrentDictionary<string, long> Counters = new();

    public static void Inc(string name, string lane = "", string handler = "", long by = 1)
    {
        var labels = new List<string>();
        if (!string.IsNullOrEmpty(lane)) labels.Add($"lane=\"{lane}\"");
        if (!string.IsNullOrEmpty(handler)) labels.Add($"handler=\"{handler}\"");
        var key = labels.Count == 0 ? name : $"{name}{{{string.Join(",", labels)}}}";
        Counters.AddOrUpdate(key, by, (_, v) => v + by);
    }

    public static string Render() =>
        string.Join("\n", Counters.OrderBy(k => k.Key, StringComparer.Ordinal).Select(kv => $"{kv.Key} {kv.Value}")) + "\n";

    public static void StartHttp(int port, ILogger log)
    {
        var listener = new HttpListener();
        listener.Prefixes.Add($"http://+:{port}/");
        try { listener.Start(); }
        catch (Exception ex) { log.LogWarning(ex, "metrics: porta {Port} indisponivel", port); return; }
        _ = Task.Run(async () =>
        {
            while (true)
            {
                var ctx = await listener.GetContextAsync();
                var bytes = Encoding.UTF8.GetBytes(ctx.Request.Url?.AbsolutePath == "/metrics" ? Render() : "");
                if (bytes.Length == 0) ctx.Response.StatusCode = 404;
                else ctx.Response.ContentType = "text/plain; version=0.0.4";
                await ctx.Response.OutputStream.WriteAsync(bytes);
                ctx.Response.Close();
            }
        });
        log.LogInformation("metrics em :{Port}/metrics", port);
    }
}

using Npgsql;

namespace Motor;

/// <summary>Refresh do catálogo a cada N segundos; erro mantém o último snapshot válido.</summary>
public sealed class CatalogLoader(CatalogStore store, ILogger<CatalogLoader> log) : BackgroundService
{
    private static int IntervalMs => int.TryParse(
        Environment.GetEnvironmentVariable("CATALOG_REFRESH_MS"), out var v) ? v : 2000;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await store.RefreshIfChangedAsync(ct);
                Metrics.Inc("catalog_refresh_ok_total");
            }
            catch (Exception ex)
            {
                Metrics.Inc("catalog_refresh_errors_total");
                log.LogWarning(ex, "refresh do catálogo falhou; mantendo snapshot {Version}", store.Current.Version);
            }
            await Task.Delay(IntervalMs, ct);
        }
    }
}

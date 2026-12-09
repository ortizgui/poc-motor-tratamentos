using System.Text.Json;
using Npgsql;

namespace Motor;

public sealed record TreatmentDef(
    string Code, int Version, string Handler, int Priority,
    string[] AllowedLanes, JsonElement MatchRules);

/// <summary>Snapshot imutável do catálogo; trocado inteiro quando config_version muda.</summary>
public sealed class CatalogSnapshot
{
    public long Version { get; init; }
    public IReadOnlyList<TreatmentDef> Treatments { get; init; } = Array.Empty<TreatmentDef>();
    public DateTimeOffset LoadedAt { get; init; } = DateTimeOffset.UtcNow;
}

public sealed class CatalogStore(NpgsqlDataSource db, ILogger<CatalogStore> log)
{
    private volatile CatalogSnapshot _current = new() { Version = -1 };

    public CatalogSnapshot Current => _current;

    public async Task<bool> RefreshIfChangedAsync(CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        long version;
        await using (var cmd = new NpgsqlCommand("SELECT version FROM config_version WHERE id = 1", conn))
            version = (long)(await cmd.ExecuteScalarAsync(ct) ?? -1L);

        if (version == _current.Version) return false;

        var list = new List<TreatmentDef>();
        await using (var cmd = new NpgsqlCommand(
            "SELECT code, version, handler, priority, allowed_lanes, match_rules " +
            "FROM treatment_definition WHERE active ORDER BY priority DESC, code ASC", conn))
        await using (var r = await cmd.ExecuteReaderAsync(ct))
        {
            while (await r.ReadAsync(ct))
            {
                list.Add(new TreatmentDef(
                    r.GetString(0), r.GetInt32(1), r.GetString(2), r.GetInt32(3),
                    r.GetFieldValue<string[]>(4),
                    JsonDocument.Parse(r.GetString(5)).RootElement.Clone()));
            }
        }

        _current = new CatalogSnapshot { Version = version, Treatments = list };
        log.LogInformation("catalogo carregado: version={Version} tratamentos={Count}", version, list.Count);
        return true;
    }
}

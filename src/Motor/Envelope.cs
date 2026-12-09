using System.Text.Json;

namespace Motor;

/// <summary>Unidade na fila: envelope com até N registros + metadados estáveis.</summary>
public sealed class Envelope
{
    public string EnvelopeId { get; init; } = Guid.NewGuid().ToString();
    public string RunId { get; init; } = "local";
    public string Lane { get; init; } = "batch";
    public string SchemaVersion { get; init; } = "v1";
    public long AcceptedAtUnixMs { get; init; } = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
    public List<JsonElement> Records { get; init; } = new();

    public static Envelope Parse(string json)
    {
        using var doc = JsonDocument.Parse(json);
        var e = doc.RootElement;
        return new Envelope
        {
            EnvelopeId = e.TryGetProperty("envelope_id", out var id) ? id.GetString()! : Guid.NewGuid().ToString(),
            RunId = e.TryGetProperty("run_id", out var run) ? run.GetString()! : "local",
            Lane = e.TryGetProperty("lane", out var lane) ? lane.GetString()! : "batch",
            SchemaVersion = e.TryGetProperty("schema_version", out var sv) ? sv.GetString()! : "v1",
            AcceptedAtUnixMs = e.TryGetProperty("accepted_at", out var at) ? at.GetInt64() : DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            Records = e.TryGetProperty("records", out var recs)
                ? recs.EnumerateArray().Select(r => r.Clone()).ToList()
                : new List<JsonElement>(),
        };
    }

    public string Serialize() => JsonSerializer.Serialize(new
    {
        envelope_id = EnvelopeId,
        run_id = RunId,
        lane = Lane,
        schema_version = SchemaVersion,
        accepted_at = AcceptedAtUnixMs,
        records = Records,
    });
}

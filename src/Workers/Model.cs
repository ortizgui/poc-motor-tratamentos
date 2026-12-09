using System.Text.Json;

namespace Workers;

/// <summary>Resultado puro de um handler: o efeito é aplicado pelo writer, não pelo handler.</summary>
public sealed record Outcome
{
    public required JsonElement Record { get; init; }
    public required string Status { get; init; }              // committed | rejected
    public string? ErrorCode { get; init; }
    public long SourceVersion { get; init; } = 1;
    public decimal Amount { get; init; }
    public string? AccountId { get; init; }
    public string? AssetId { get; init; }
    public DateTimeOffset? WindowStart { get; init; }
    public string? CanonicalJson { get; init; }

    public string EventId => Record.GetProperty("event_id").GetString()!;
    public string SourceSystem => Record.TryGetProperty("source_system", out var v) ? v.GetString() ?? "poc" : "poc";
    public string SourceId => Record.TryGetProperty("source_id", out var v) ? v.GetString() ?? "" : "";
    public DateOnly BusinessDate => DateOnly.Parse(
        Record.TryGetProperty("business_date", out var v) ? v.GetString()! : DateTime.UtcNow.ToString("yyyy-MM-dd"));
}

public sealed record EnvelopeMessage(
    string EnvelopeId, string RunId, string Lane, string Handler,
    string TreatmentCode, int TreatmentVersion, List<JsonElement> Records)
{
    public static EnvelopeMessage Parse(string json)
    {
        using var doc = JsonDocument.Parse(json);
        var e = doc.RootElement;
        return new EnvelopeMessage(
            Str(e, "envelope_id", Guid.NewGuid().ToString()),
            Str(e, "run_id", "local"),
            Str(e, "lane", "batch"),
            Str(e, "handler", ""),
            Str(e, "treatment_code", ""),
            e.TryGetProperty("treatment_version", out var tv) ? tv.GetInt32() : 1,
            e.TryGetProperty("records", out var r) ? r.EnumerateArray().Select(x => x.Clone()).ToList() : new());
    }

    private static string Str(JsonElement e, string name, string fallback)
        => e.TryGetProperty(name, out var v) ? v.GetString() ?? fallback : fallback;
}

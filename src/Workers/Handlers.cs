using System.Text.Json;

namespace Workers;

public interface IHandler
{
    string Name { get; }
    Outcome Evaluate(JsonElement record, string lane);
}

public static class HandlerRegistry
{
    private static readonly Dictionary<string, IHandler> Map = new(StringComparer.Ordinal)
    {
        ["validate_contract"] = new ValidateContractHandler(),
        ["map_layout"] = new MapLayoutHandler(),
        ["enrich_lookup"] = new EnrichLookupHandler(),
        ["aggregate_window"] = new AggregateWindowHandler(),
        ["dedupe_upsert"] = new DedupeUpsertHandler(),
    };

    public static IHandler? Get(string name) => Map.GetValueOrDefault(name);
    public static IEnumerable<string> Names => Map.Keys;
}

file static class H
{
    public static string? Field(JsonElement r, string name)
        => r.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    public static decimal Decimal(JsonElement r, string name)
        => r.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number ? v.GetDecimal() : 0m;

    public static Outcome Reject(JsonElement r, string code) =>
        new() { Record = r, Status = "rejected", ErrorCode = code };

    public static long Version(JsonElement r) =>
        r.TryGetProperty("source_version", out var v) && v.ValueKind == JsonValueKind.Number ? v.GetInt64() : 1L;
}

file sealed class ValidateContractHandler : IHandler
{
    public string Name => "validate_contract";

    public Outcome Evaluate(JsonElement record, string lane)
    {
        var sourceId = H.Field(record, "source_id");
        if (string.IsNullOrWhiteSpace(sourceId)) return H.Reject(record, "missing_source_id");

        var type = H.Field(record, "record_type");
        if (string.IsNullOrWhiteSpace(type)) return H.Reject(record, "missing_record_type");

        if (H.Decimal(record, "amount") < 0) return H.Reject(record, "negative_amount");

        if (!record.TryGetProperty("business_date", out var bd) || bd.ValueKind != JsonValueKind.String ||
            !DateOnly.TryParse(bd.GetString(), out _)) return H.Reject(record, "invalid_business_date");

        return new Outcome
        {
            Record = record, Status = "committed",
            Amount = H.Decimal(record, "amount"),
            SourceVersion = H.Version(record),
            AccountId = H.Field(record, "account_id"),
        };
    }
}

file sealed class MapLayoutHandler : IHandler
{
    public string Name => "map_layout";

    public Outcome Evaluate(JsonElement record, string lane)
    {
        var account = H.Field(record, "account_id");
        if (string.IsNullOrWhiteSpace(account)) return H.Reject(record, "missing_account_id");

        var canonical = JsonSerializer.Serialize(new
        {
            position_id = H.Field(record, "source_id"),
            account_id = account,
            quantity = H.Decimal(record, "quantity"),
            amount = H.Decimal(record, "amount"),
            reference_date = H.Field(record, "reference_date") ?? H.Field(record, "business_date"),
        });

        return new Outcome
        {
            Record = record, Status = "committed",
            Amount = H.Decimal(record, "amount"),
            SourceVersion = H.Version(record),
            AccountId = account,
            CanonicalJson = canonical,
        };
    }
}

file sealed class EnrichLookupHandler : IHandler
{
    public string Name => "enrich_lookup";

    public Outcome Evaluate(JsonElement record, string lane)
    {
        // a validação de existência em ref_customer acontece no writer (consulta em lote);
        // aqui só marcamos o que é pré-requisito de formato
        var customer = H.Field(record, "customer_id");
        if (string.IsNullOrWhiteSpace(customer)) return H.Reject(record, "missing_customer_id");

        return new Outcome
        {
            Record = record, Status = "committed",
            Amount = H.Decimal(record, "amount"),
            SourceVersion = H.Version(record),
            AccountId = H.Field(record, "account_id"),
        };
    }
}

file sealed class AggregateWindowHandler : IHandler
{
    public string Name => "aggregate_window";

    public Outcome Evaluate(JsonElement record, string lane)
    {
        if (lane != "batch") return H.Reject(record, "lane_not_allowed");

        var account = H.Field(record, "account_id");
        var asset = H.Field(record, "asset_id");
        if (string.IsNullOrWhiteSpace(account) || string.IsNullOrWhiteSpace(asset))
            return H.Reject(record, "missing_aggregate_key");

        var ws = H.Field(record, "window_start");
        if (ws is null || !DateTimeOffset.TryParse(ws, out var when))
            return H.Reject(record, "missing_window_start");

        return new Outcome
        {
            Record = record, Status = "committed",
            Amount = H.Decimal(record, "amount"),
            SourceVersion = H.Version(record),
            AccountId = account, AssetId = asset, WindowStart = when,
        };
    }
}

file sealed class DedupeUpsertHandler : IHandler
{
    public string Name => "dedupe_upsert";

    public Outcome Evaluate(JsonElement record, string lane)
        => new()
        {
            Record = record, Status = "committed",
            Amount = H.Decimal(record, "amount"),
            SourceVersion = H.Version(record),
            AccountId = H.Field(record, "account_id"),
        };
}

using System.Text.Json;

namespace Motor;

/// <summary>
/// ÚNICA implementação de classificação, usada pelas duas lanes (AC18).
/// First-match por priority desc, desempate por code asc.
/// </summary>
public static class Classifier
{
    public static TreatmentDef? Classify(CatalogSnapshot catalog, JsonElement record, string lane)
    {
        foreach (var t in catalog.Treatments)
        {
            if (!t.AllowedLanes.Contains(lane, StringComparer.Ordinal)) continue;
            if (Matches(t.MatchRules, record)) return t;
        }
        return null;
    }

    private static bool Matches(JsonElement rules, JsonElement record)
    {
        if (rules.ValueKind != JsonValueKind.Object) return false;

        if (rules.TryGetProperty("all", out var all))
            foreach (var clause in all.EnumerateArray())
                if (!Clause(clause, record)) return false;

        if (rules.TryGetProperty("any", out var any))
        {
            var ok = false;
            foreach (var clause in any.EnumerateArray())
                if (Clause(clause, record)) { ok = true; break; }
            if (!ok) return false;
        }

        if (rules.TryGetProperty("none", out var none))
            foreach (var clause in none.EnumerateArray())
                if (Clause(clause, record)) return false;

        return true;
    }

    private static bool Clause(JsonElement clause, JsonElement record)
    {
        var field = clause.GetProperty("field").GetString()!;
        if (!record.TryGetProperty(field, out var value)) return false;

        if (clause.TryGetProperty("eq", out var eq))
            return eq.ValueKind switch
            {
                JsonValueKind.Number => value.ValueKind == JsonValueKind.Number && value.GetDecimal() == eq.GetDecimal(),
                JsonValueKind.String => value.ValueKind == JsonValueKind.String && value.GetString() == eq.GetString(),
                JsonValueKind.True or JsonValueKind.False => value.GetBoolean() == eq.GetBoolean(),
                _ => false,
            };

        if (clause.TryGetProperty("in", out var arr))
        {
            foreach (var candidate in arr.EnumerateArray())
            {
                if (candidate.ValueKind == JsonValueKind.String &&
                    value.ValueKind == JsonValueKind.String &&
                    candidate.GetString() == value.GetString()) return true;
            }
            return false;
        }

        if (clause.TryGetProperty("lt", out var lt))
            return value.ValueKind == JsonValueKind.Number && value.GetDecimal() < lt.GetDecimal();

        if (clause.TryGetProperty("gt", out var gt))
            return value.ValueKind == JsonValueKind.Number && value.GetDecimal() > gt.GetDecimal();

        if (clause.TryGetProperty("exists", out var ex))
            return ex.GetBoolean() == (value.ValueKind != JsonValueKind.Null);

        if (clause.TryGetProperty("contains", out var sub))
            return value.ValueKind == JsonValueKind.String &&
                   value.GetString()!.Contains(sub.GetString()!, StringComparison.OrdinalIgnoreCase);

        return false;
    }
}

using System.Text.Json;
using Npgsql;

namespace Motor;

public sealed record PendingMessage(long Id, string QueueName, string Lane, string Payload, Guid EventId);

/// <summary>
/// Decisão + outbox no mesmo commit. Relay lê pending com FOR UPDATE SKIP LOCKED,
/// publica em SQS e marca published_at.
/// </summary>
public sealed class OutboxStore(NpgsqlDataSource db)
{
    public async Task<int> PersistDecisionsAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, Envelope envelope,
        IReadOnlyList<(JsonElement Record, TreatmentDef Treatment)> classified,
        long configVersion, CancellationToken ct)
    {
        if (classified.Count == 0) return 0;

        // 1) decisão por event_id
        await using (var cmd = new NpgsqlCommand(
            "INSERT INTO decision (event_id, run_id, lane, treatment_code, treatment_version, handler, config_version) " +
            "VALUES (@e, @r, @l, @c, @v, @h, @cv) ON CONFLICT (event_id) DO NOTHING", conn, tx))
        {
            var p = new[]
            {
                new NpgsqlParameter("e", NpgsqlTypes.NpgsqlDbType.Uuid),
                new NpgsqlParameter("r", NpgsqlTypes.NpgsqlDbType.Uuid),
                new NpgsqlParameter("l", NpgsqlTypes.NpgsqlDbType.Text),
                new NpgsqlParameter("c", NpgsqlTypes.NpgsqlDbType.Text),
                new NpgsqlParameter("v", NpgsqlTypes.NpgsqlDbType.Integer),
                new NpgsqlParameter("h", NpgsqlTypes.NpgsqlDbType.Text),
                new NpgsqlParameter("cv", NpgsqlTypes.NpgsqlDbType.Bigint),
            };
            cmd.Parameters.AddRange(p);

            foreach (var (record, t) in classified)
            {
                var eventId = record.GetProperty("event_id").GetString()!;
                p[0].Value = Guid.Parse(eventId);
                p[1].Value = Guid.Parse(envelope.RunId);
                p[2].Value = envelope.Lane;
                p[3].Value = t.Code;
                p[4].Value = t.Version;
                p[5].Value = t.Handler;
                p[6].Value = configVersion;
                await cmd.ExecuteNonQueryAsync(ct);
            }
        }

        // 2) um envelope de saída por (handler, lane) — não uma mensagem por registro
        var groups = classified
            .GroupBy(x => (x.Treatment.Handler, Lane: envelope.Lane))
            .ToList();

        foreach (var g in groups)
        {
            var body = JsonSerializer.Serialize(new
            {
                envelope_id = Guid.NewGuid().ToString(),
                parent_envelope_id = envelope.EnvelopeId,
                run_id = envelope.RunId,
                lane = g.Key.Lane,
                handler = g.Key.Handler,
                treatment_code = g.First().Treatment.Code,
                treatment_version = g.First().Treatment.Version,
                accepted_at = envelope.AcceptedAtUnixMs,
                records = g.Select(x => x.Record),
            });

            await using var cmd = new NpgsqlCommand(
                "INSERT INTO outbox (event_id, envelope_id, queue_name, lane, payload) " +
                "VALUES (@e, @env, @q, @l, @p::jsonb)", conn, tx);
            cmd.Parameters.AddWithValue("e", Guid.Parse(g.First().Record.GetProperty("event_id").GetString()!));
            cmd.Parameters.AddWithValue("env", Guid.Parse(envelope.EnvelopeId));
            cmd.Parameters.AddWithValue("q", $"treatment.{g.Key.Handler}.{g.Key.Lane}");
            cmd.Parameters.AddWithValue("l", g.Key.Lane);
            cmd.Parameters.AddWithValue("p", body);
            await cmd.ExecuteNonQueryAsync(ct);
        }

        return groups.Count;
    }

    public async Task<List<PendingMessage>> ClaimAsync(NpgsqlConnection conn, string lane, int limit, CancellationToken ct)
    {
        var list = new List<PendingMessage>();
        await using var tx = await conn.BeginTransactionAsync(ct);
        await using (var cmd = new NpgsqlCommand(
            "SELECT id, queue_name, lane, payload::text, event_id FROM outbox " +
            "WHERE published_at IS NULL AND lane = @l ORDER BY id LIMIT @n FOR UPDATE SKIP LOCKED", conn, tx))
        {
            cmd.Parameters.AddWithValue("l", lane);
            cmd.Parameters.AddWithValue("n", limit);
            await using var r = await cmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
                list.Add(new PendingMessage(r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetString(3), r.GetGuid(4)));
        }
        await tx.CommitAsync(ct);
        return list;
    }

    public async Task MarkPublishedAsync(NpgsqlConnection conn, IEnumerable<long> ids, CancellationToken ct)
    {
        var arr = ids.ToArray();
        if (arr.Length == 0) return;
        await using var cmd = new NpgsqlCommand(
            "UPDATE outbox SET published_at = now(), attempts = attempts + 1 WHERE id = ANY(@ids)", conn);
        cmd.Parameters.AddWithValue("ids", arr);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task MarkFailedAsync(NpgsqlConnection conn, IEnumerable<long> ids, string error, CancellationToken ct)
    {
        var arr = ids.ToArray();
        if (arr.Length == 0) return;
        await using var cmd = new NpgsqlCommand(
            "UPDATE outbox SET attempts = attempts + 1, last_error = @e WHERE id = ANY(@ids)", conn);
        cmd.Parameters.AddWithValue("ids", arr);
        cmd.Parameters.AddWithValue("e", error.Length > 500 ? error[..500] : error);
        await cmd.ExecuteNonQueryAsync(ct);
    }
}

using Npgsql;
using NpgsqlTypes;

namespace Workers;

/// <summary>
/// Grava o lote inteiro em UMA transação: inbox(event_id) + efeito + estado terminal.
/// Idempotência: quem já está no inbox não reaplica efeito (o insert em inbox devolve só os novos).
/// </summary>
public sealed class Store(NpgsqlDataSource db, ILogger<Store> log)
{
    public async Task<(int inserted, int duplicated)> WriteAsync(
        EnvelopeMessage envelope, string handler, IReadOnlyList<Outcome> outcomes, CancellationToken ct)
    {
        if (outcomes.Count == 0) return (0, 0);

        var missingCustomers = await MissingCustomersAsync(outcomes, handler, ct);
        if (missingCustomers.Count > 0)
        {
            outcomes = outcomes.Select(o =>
                missingCustomers.Contains(o.Record.TryGetProperty("customer_id", out var c) ? c.GetString() ?? "" : "")
                    ? new Outcome { Record = o.Record, Status = "rejected", ErrorCode = "customer_not_found",
                                    SourceVersion = o.SourceVersion, Amount = o.Amount }
                    : o).ToList();
        }

        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        await Exec(conn, tx, "CREATE TEMP TABLE stg_in (event_id uuid, source_system text, source_id text,"
            + " business_date date, source_version bigint, status text, error_code text, amount numeric(18,2),"
            + " account_id text, asset_id text, window_start timestamptz, canonical jsonb, payload jsonb)"
            + " ON COMMIT DROP", ct);
        await Exec(conn, tx, "CREATE TEMP TABLE new_ids (event_id uuid) ON COMMIT DROP", ct);
        await Exec(conn, tx, "CREATE TEMP TABLE agg_new (agg_key text, window_start timestamptz, delta numeric(18,2))"
            + " ON COMMIT DROP", ct);

        await using (var imp = await conn.BeginBinaryImportAsync(
            "COPY stg_in (event_id, source_system, source_id, business_date, source_version, status, error_code,"
            + " amount, account_id, asset_id, window_start, canonical, payload) FROM STDIN (FORMAT BINARY)", ct))
        {
            foreach (var o in outcomes)
            {
                await imp.StartRowAsync(ct);
                await imp.WriteAsync(Guid.Parse(o.EventId), NpgsqlDbType.Uuid, ct);
                await imp.WriteAsync(o.SourceSystem, NpgsqlDbType.Text, ct);
                await imp.WriteAsync(o.SourceId, NpgsqlDbType.Text, ct);
                await imp.WriteAsync(o.BusinessDate, NpgsqlDbType.Date, ct);
                await imp.WriteAsync(o.SourceVersion, NpgsqlDbType.Bigint, ct);
                await imp.WriteAsync(o.Status, NpgsqlDbType.Text, ct);
                await imp.WriteAsync((object?)o.ErrorCode ?? DBNull.Value, NpgsqlDbType.Text, ct);
                await imp.WriteAsync(o.Amount, NpgsqlDbType.Numeric, ct);
                await imp.WriteAsync((object?)o.AccountId ?? DBNull.Value, NpgsqlDbType.Text, ct);
                await imp.WriteAsync((object?)o.AssetId ?? DBNull.Value, NpgsqlDbType.Text, ct);
                if (o.WindowStart is null)
                    await imp.WriteNullAsync(ct);
                else
                    await imp.WriteAsync(o.WindowStart.Value, NpgsqlDbType.TimestampTz, ct);
                await imp.WriteAsync((object?)o.CanonicalJson ?? DBNull.Value, NpgsqlDbType.Jsonb, ct);
                await imp.WriteAsync(o.Record.GetRawText(), NpgsqlDbType.Jsonb, ct);
            }
            await imp.CompleteAsync(ct);
        }

        // inbox: só os event_id novos entram em new_ids
        var inserted = await Exec(conn, tx,
            "WITH ins AS (" +
            "  INSERT INTO inbox (event_id, run_id, handler)" +
            "  SELECT event_id, @run, @handler FROM stg_in" +
            "  ON CONFLICT (event_id) DO NOTHING RETURNING event_id)" +
            " INSERT INTO new_ids (event_id) SELECT event_id FROM ins", ct,
            ("run", Guid.Parse(envelope.RunId)), ("handler", handler));

        var newCount = await Scalar(conn, tx, "SELECT count(*) FROM new_ids", ct);

        await Exec(conn, tx,
            "INSERT INTO treatment_result (event_id, run_id, treatment_code, treatment_version, lane, status, error_code)" +
            " SELECT s.event_id, @run, @code, @ver, @lane, s.status, s.error_code" +
            " FROM stg_in s JOIN new_ids n USING (event_id)" +
            " ON CONFLICT (event_id) DO NOTHING", ct,
            ("run", Guid.Parse(envelope.RunId)), ("code", envelope.TreatmentCode),
            ("ver", envelope.TreatmentVersion), ("lane", envelope.Lane));

        await Exec(conn, tx,
            // DISTINCT ON escolhe a revisão vencedora dentro do lote: sem isso o Postgres
            // rejeita "ON CONFLICT DO UPDATE cannot affect row a second time"
            "INSERT INTO record (record_uid, run_id, source_system, source_id, source_version, business_date," +
            " treatment_code, treatment_version, lane, amount, payload)" +
            " SELECT DISTINCT ON (s.source_system, s.source_id, s.business_date)" +
            " s.event_id, @run, s.source_system, s.source_id, s.source_version, s.business_date," +
            " @code, @ver, @lane, s.amount," +
            " jsonb_build_object('original', s.payload, 'canonical', s.canonical)" +
            " FROM stg_in s JOIN new_ids n USING (event_id)" +
            " WHERE s.status = 'committed'" +
            " ORDER BY s.source_system, s.source_id, s.business_date, s.source_version DESC" +
            " ON CONFLICT (source_system, source_id, business_date) DO UPDATE" +
            "   SET amount = EXCLUDED.amount, source_version = EXCLUDED.source_version," +
            "       payload = EXCLUDED.payload, committed_at = now()" +
            "   WHERE EXCLUDED.source_version > record.source_version", ct,
            ("run", Guid.Parse(envelope.RunId)), ("code", envelope.TreatmentCode),
            ("ver", envelope.TreatmentVersion), ("lane", envelope.Lane));

        if (handler == "aggregate_window")
        {
            await Exec(conn, tx,
                "WITH ins AS (" +
                "  INSERT INTO aggregate_contribution (event_id, agg_key, window_start, delta)" +
                "  SELECT s.event_id, s.account_id || '|' || s.asset_id, s.window_start, s.amount" +
                "  FROM stg_in s JOIN new_ids n USING (event_id)" +
                "  WHERE s.status = 'committed'" +
                "  ON CONFLICT (event_id, agg_key, window_start) DO NOTHING" +
                "  RETURNING agg_key, window_start, delta)" +
                " INSERT INTO agg_new (agg_key, window_start, delta) SELECT agg_key, window_start, delta FROM ins", ct);

            await Exec(conn, tx,
                "INSERT INTO aggregate_result (agg_key, window_start, total, events)" +
                " SELECT agg_key, window_start, sum(delta), count(*) FROM agg_new GROUP BY 1,2" +
                " ON CONFLICT (agg_key, window_start) DO UPDATE" +
                "   SET total = aggregate_result.total + EXCLUDED.total," +
                "       events = aggregate_result.events + EXCLUDED.events, updated_at = now()", ct);
        }

        await tx.CommitAsync(ct);
        Metrics.Inc("worker_records_total", envelope.Lane, handler, newCount);
        return ((int)newCount, outcomes.Count - (int)newCount);
    }

    private async Task<HashSet<string>> MissingCustomersAsync(
        IReadOnlyList<Outcome> outcomes, string handler, CancellationToken ct)
    {
        var missing = new HashSet<string>(StringComparer.Ordinal);
        if (handler != "enrich_lookup") return missing;

        var ids = outcomes
            .Select(o => o.Record.TryGetProperty("customer_id", out var c) ? c.GetString() : null)
            .Where(x => !string.IsNullOrEmpty(x)).Select(x => x!).Distinct().ToArray();

        await using var conn = await db.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand("SELECT customer_id FROM ref_customer WHERE customer_id = ANY(@ids)", conn);
        cmd.Parameters.AddWithValue("ids", ids);
        var found = new HashSet<string>(StringComparer.Ordinal);
        await using (var r = await cmd.ExecuteReaderAsync(ct))
            while (await r.ReadAsync(ct)) found.Add(r.GetString(0));

        foreach (var id in ids)
            if (!found.Contains(id)) missing.Add(id);
        return missing;
    }

    private static async Task<int> Exec(NpgsqlConnection conn, NpgsqlTransaction tx, string sql,
        CancellationToken ct, params (string Name, object Value)[] args)
    {
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        foreach (var (name, value) in args) cmd.Parameters.AddWithValue(name, value);
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> Scalar(NpgsqlConnection conn, NpgsqlTransaction tx, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        return (long)(await cmd.ExecuteScalarAsync(ct) ?? 0L);
    }
}

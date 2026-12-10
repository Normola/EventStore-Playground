using Npgsql;

namespace ShoppingCart.Infrastructure.Projections;

/// <summary>Tiny helpers so projection code reads as SQL, not ADO.NET plumbing.</summary>
public static class Sql
{
    public static async Task<int> ExecAsync(this NpgsqlConnection conn, NpgsqlTransaction? tx, string sql,
        CancellationToken ct = default, params (string Name, object? Value)[] args)
    {
        await using var cmd = Command(conn, tx, sql, args);
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    public static async Task<T?> ScalarAsync<T>(this NpgsqlConnection conn, NpgsqlTransaction? tx, string sql,
        CancellationToken ct = default, params (string Name, object? Value)[] args)
    {
        await using var cmd = Command(conn, tx, sql, args);
        var result = await cmd.ExecuteScalarAsync(ct);
        return result is null or DBNull ? default : (T)Convert.ChangeType(result, Nullable.GetUnderlyingType(typeof(T)) ?? typeof(T));
    }

    /// <summary>Runs a query and maps each row.</summary>
    public static async Task<List<T>> QueryAsync<T>(this NpgsqlConnection conn, string sql, Func<NpgsqlDataReader, T> map,
        CancellationToken ct = default, params (string Name, object? Value)[] args)
    {
        await using var cmd = Command(conn, null, sql, args);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        var rows = new List<T>();
        while (await reader.ReadAsync(ct))
            rows.Add(map(reader));
        return rows;
    }

    private static NpgsqlCommand Command(NpgsqlConnection conn, NpgsqlTransaction? tx, string sql, (string Name, object? Value)[] args)
    {
        var cmd = new NpgsqlCommand(sql, conn, tx);
        foreach (var (name, value) in args)
            cmd.Parameters.AddWithValue(name, value ?? DBNull.Value);
        return cmd;
    }
}

using Npgsql;

namespace NerdbankUnifiedServer;

public sealed record ChatMessageRecord(long Id, string RoomId, string SenderId, string Message, DateTimeOffset CreatedAt);

public sealed class ChatRepository
{
    private readonly NpgsqlDataSource _dataSource;

    public ChatRepository(NpgsqlDataSource dataSource)
    {
        _dataSource = dataSource;
    }

    public async Task EnsureSchemaAsync(CancellationToken ct = default)
    {
        const string sql = """
            CREATE TABLE IF NOT EXISTS chat_messages (
                id BIGSERIAL PRIMARY KEY,
                room_id VARCHAR(128) NOT NULL,
                sender_id VARCHAR(128) NOT NULL,
                message TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_chat_messages_room_id ON chat_messages (room_id, id DESC);
            """;
        await using var conn = await _dataSource.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<IReadOnlyList<ChatMessageRecord>> GetRecentMessagesAsync(string roomId, int limit = 50, CancellationToken ct = default)
    {
        const string sql = """
            SELECT id, room_id, sender_id, message, created_at
            FROM chat_messages
            WHERE room_id = @roomId
            ORDER BY id DESC
            LIMIT @limit;
            """;

        var list = new List<ChatMessageRecord>(limit);
        await using var conn = await _dataSource.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("roomId", roomId);
        cmd.Parameters.AddWithValue("limit", limit);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            list.Add(new ChatMessageRecord(
                reader.GetInt64(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetString(3),
                reader.GetFieldValue<DateTimeOffset>(4)
            ));
        }

        list.Reverse();
        return list;
    }

    public async Task BulkInsertAsync(IReadOnlyList<ChatMessageRecord> batch, CancellationToken ct = default)
    {
        if (batch.Count == 0) return;

        await using var conn = await _dataSource.OpenConnectionAsync(ct);
        await using var writer = await conn.BeginBinaryImportAsync(
            "COPY chat_messages (room_id, sender_id, message, created_at) FROM STDIN (FORMAT BINARY)", ct);

        foreach (var item in batch)
        {
            await writer.StartRowAsync(ct);
            await writer.WriteAsync(item.RoomId, NpgsqlTypes.NpgsqlDbType.Varchar, ct);
            await writer.WriteAsync(item.SenderId, NpgsqlTypes.NpgsqlDbType.Varchar, ct);
            await writer.WriteAsync(item.Message, NpgsqlTypes.NpgsqlDbType.Text, ct);
            await writer.WriteAsync(item.CreatedAt.UtcDateTime, NpgsqlTypes.NpgsqlDbType.TimestampTz, ct);
        }

        await writer.CompleteAsync(ct);
    }
}

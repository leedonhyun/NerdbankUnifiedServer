using System.Text.Json;
using Npgsql;

namespace NerdbankUnifiedServer.Backplanes;

public sealed class PostgresSessionBackplane : ISessionBackplane
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly string _channelName;
    private readonly string _nodeId;
    private readonly ILogger<PostgresSessionBackplane> _logger;

    private CancellationTokenSource? _listenCts;
    private Task? _listenLoopTask;
    private Func<BackplaneEnvelope, Task>? _localHandler;

    public string ProviderName => "Postgres";

    public PostgresSessionBackplane(
        NpgsqlDataSource dataSource,
        IConfiguration config,
        ILogger<PostgresSessionBackplane> logger)
    {
        _dataSource = dataSource;
        _channelName = config["Backplane:Postgres:ChannelName"] ?? "wt_cluster_events";
        _nodeId = config["NodeId"] ?? Environment.MachineName;
        _logger = logger;
    }

    public void BindLocalDispatcher(Func<BackplaneEnvelope, Task> localHandler)
        => _localHandler = localHandler;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _listenCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _listenLoopTask = Task.Run(() => ListenLoopAsync(_listenCts.Token), _listenCts.Token);
        _logger.LogInformation("[Backplane: Postgres LISTEN/NOTIFY] 시작 (NodeId={NodeId}, Channel={Channel})", _nodeId, _channelName);
        return Task.CompletedTask;
    }

    private async Task ListenLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await using var conn = await _dataSource.OpenConnectionAsync(ct);
                conn.Notification += async (_, args) =>
                {
                    if (_localHandler is null || string.IsNullOrEmpty(args.Payload)) return;
                    try
                    {
                        var env = JsonSerializer.Deserialize<BackplaneEnvelope>(args.Payload);
                        if (env is not null)
                        {
                            await _localHandler(env);
                        }
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "[PostgresBackplane] Notification 처리 오류");
                    }
                };

                await using (var cmd = new NpgsqlCommand($"LISTEN {_channelName};", conn))
                {
                    await cmd.ExecuteNonQueryAsync(ct);
                }

                while (!ct.IsCancellationRequested)
                {
                    await conn.WaitAsync(ct);
                }
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "[PostgresBackplane] LISTEN 연결 끊김. 2초 후 재연결...");
                await Task.Delay(2000, ct);
            }
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_listenCts is not null)
        {
            _listenCts.Cancel();
            if (_listenLoopTask is not null)
            {
                try { await _listenLoopTask; } catch { }
            }
        }
    }

    public Task RegisterUserSessionAsync(string userId, string nodeId, CancellationToken ct = default) => Task.CompletedTask;
    public Task UnregisterUserSessionAsync(string userId, string nodeId, CancellationToken ct = default) => Task.CompletedTask;
    public Task AddRoomMemberAsync(string roomId, string userId, CancellationToken ct = default) => Task.CompletedTask;
    public Task RemoveRoomMemberAsync(string roomId, string userId, CancellationToken ct = default) => Task.CompletedTask;

    public Task PublishToTopicAsync(string topic, string rawJson, CancellationToken ct = default)
        => NotifyAsync(new BackplaneEnvelope(_nodeId, BackplaneEnvelopeKind.TopicPublish, topic, PayloadJson: rawJson), ct);

    public Task SendToUserAsync(string targetUserId, string rawJson, CancellationToken ct = default)
        => NotifyAsync(new BackplaneEnvelope(_nodeId, BackplaneEnvelopeKind.DirectUserSignal, targetUserId, PayloadJson: rawJson), ct);

    public async Task RelaySmallFilePacketAsync(string roomId, byte[] packetBytes, CancellationToken ct = default)
    {
        var env = new BackplaneEnvelope(_nodeId, BackplaneEnvelopeKind.SmallFileChunk, roomId, BinaryPayload: packetBytes);
        string json = JsonSerializer.Serialize(env);

        if (System.Text.Encoding.UTF8.GetByteCount(json) > 7800)
        {
            _logger.LogWarning("[PostgresBackplane] pg_notify 8KB 한도 초과 소용량 릴레이는 로컬 노드에만 전달됩니다.");
            if (_localHandler is not null) await _localHandler(env);
            return;
        }

        await NotifyAsync(env, ct);
    }

    private async Task NotifyAsync(BackplaneEnvelope env, CancellationToken ct)
    {
        string json = JsonSerializer.Serialize(env);
        await using var conn = await _dataSource.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand("SELECT pg_notify(@ch, @payload);", conn);
        cmd.Parameters.AddWithValue("ch", _channelName);
        cmd.Parameters.AddWithValue("payload", json);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public ValueTask DisposeAsync()
    {
        _listenCts?.Dispose();
        return ValueTask.CompletedTask;
    }
}

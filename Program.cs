using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Nerdbank.Streams;
using Npgsql;
using NerdbankUnifiedServer;
using NerdbankUnifiedServer.Backplanes;

var builder = WebApplication.CreateBuilder(args);

// 1. 스레드 풀 고갈 방지 (10만 동시 접속 대비)
ThreadPool.SetMinThreads(workerThreads: 500, completionPortThreads: 500);

builder.WebHost.ConfigureKestrel(options =>
{
    options.Limits.MaxConcurrentConnections = 150_000;
    options.Limits.KeepAliveTimeout = TimeSpan.FromMinutes(10);
    options.Limits.MaxRequestBodySize = null;
    options.Limits.MinResponseDataRate = null;
    options.Limits.MinRequestBodyDataRate = null;

    options.ListenAnyIP(5001, listenOptions =>
    {
        // QUIC/UDP 대신 표준 HTTP/1.1 및 HTTP/2 (WebSocket 지원)
        listenOptions.Protocols = HttpProtocols.Http1AndHttp2;
    });
});

// 2. PostgreSQL NpgsqlDataSource & Repository 등록
var pgConnString = builder.Configuration.GetConnectionString("Postgres")
    ?? "Host=localhost;Port=5432;Database=realtime_db;Username=postgres;Password=postgres;Pooling=true;Minimum Pool Size=10;Maximum Pool Size=50;";

builder.Services.AddSingleton(_ => new NpgsqlDataSourceBuilder(pgConnString).Build());
builder.Services.AddSingleton<ChatRepository>();

// 3. DB 배치 적재 워커 등록
builder.Services.AddSingleton<DbBatchWriterWorker>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<DbBatchWriterWorker>());

// 4. 클러스터 백플레인 선택 (Redis | Postgres | Nats)
var backplaneProvider = builder.Configuration["Backplane:Provider"]?.Trim() ?? "Postgres";
switch (backplaneProvider.ToLowerInvariant())
{
    case "redis":
        builder.Services.AddSingleton<ISessionBackplane, RedisSessionBackplane>();
        break;
    case "nats":
    case "jetstream":
        builder.Services.AddSingleton<ISessionBackplane, NatsSessionBackplane>();
        break;
    case "postgres":
    case "postgresql":
    default:
        builder.Services.AddSingleton<ISessionBackplane, PostgresSessionBackplane>();
        break;
}
builder.Services.AddHostedService(sp => sp.GetRequiredService<ISessionBackplane>());

builder.Services.AddSingleton<MultiplexedSessionBroker>();
builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
        policy.AllowAnyOrigin().AllowAnyHeader().AllowAnyMethod());
});

var app = builder.Build();

var nodeId = app.Configuration["NodeId"] ?? Environment.MachineName;
Console.WriteLine($"==================================================");
Console.WriteLine($"[Nerdbank.Streams Cluster Node] NodeId: {nodeId} | Backplane: {backplaneProvider}");
Console.WriteLine($"==================================================");

try
{
    using var scope = app.Services.CreateScope();
    var repo = scope.ServiceProvider.GetRequiredService<ChatRepository>();
    await repo.EnsureSchemaAsync();
}
catch (Exception ex)
{
    Console.WriteLine($"[경고] PostgreSQL 초기 연결 실패 (DB 실행 여부를 확인하세요): {ex.Message}");
}

var configuredUploadPath = app.Configuration["Storage:UploadPath"] ?? "uploads";
var uploadRoot = Path.IsPathRooted(configuredUploadPath)
    ? configuredUploadPath
    : Path.Combine(app.Environment.ContentRootPath, configuredUploadPath);
Directory.CreateDirectory(uploadRoot);

app.UseCors();
app.UseDefaultFiles();
app.UseStaticFiles();

app.UseWebSockets(new WebSocketOptions
{
    KeepAliveInterval = TimeSpan.FromSeconds(20)
});

// =========================================================================
// [스트림 그룹 A] 단일 WebSocket 연결 내 Nerdbank.Streams MultiplexingStream 세션
// =========================================================================
app.Map("/ws/unified", async (HttpContext context, MultiplexedSessionBroker broker) =>
{
    if (!context.WebSockets.IsWebSocketRequest)
    {
        context.Response.StatusCode = StatusCodes.Status400BadRequest;
        return;
    }

    using WebSocket webSocket = await context.WebSockets.AcceptWebSocketAsync();
    var clientId = context.Request.Query["userId"].ToString();
    if (string.IsNullOrEmpty(clientId)) clientId = Guid.NewGuid().ToString("N");

    // WebSocket -> IDuplexPipe 변환 후 Nerdbank.Streams MultiplexingStream(V3) 구성
    var pipe = webSocket.UsePipe();
    await using var mxStream = await MultiplexingStream.CreateAsync(pipe, new MultiplexingStream.Options
    {
        ProtocolMajorVersion = 3
    }, context.RequestAborted);

    await broker.HandleSessionAsync(clientId, mxStream, context.RequestAborted);
});

// =========================================================================
// [스트림 그룹 B] 대용량 파일 하이브리드 아키텍처 (HTTP 스트리밍 업로드 & Range 다운로드)
// =========================================================================
app.MapPost("/api/files/upload", async (
    HttpRequest request,
    MultiplexedSessionBroker broker,
    DbBatchWriterWorker batchWriter,
    CancellationToken ct) =>
{
    var roomId = request.Query["roomId"].ToString();
    var userId = request.Query["userId"].ToString();
    var rawFileName = request.Query["fileName"].ToString();

    if (string.IsNullOrWhiteSpace(roomId) || string.IsNullOrWhiteSpace(rawFileName))
        return Results.BadRequest("roomId와 fileName 쿼리 파라미터가 필요합니다.");

    if (string.IsNullOrWhiteSpace(userId))
        userId = "anonymous";

    var safeOriginalName = Path.GetFileName(rawFileName);
    var fileId = $"{DateTimeOffset.UtcNow:yyyyMMddHHmmss}_{Guid.NewGuid():N}";
    var storedFileName = $"{fileId}_{safeOriginalName}";
    var fullPath = Path.Combine(uploadRoot, storedFileName);

    long totalBytes = 0;
    await using (var fs = new FileStream(
        fullPath,
        FileMode.CreateNew,
        FileAccess.Write,
        FileShare.None,
        bufferSize: 65536,
        useAsync: true))
    {
        await request.Body.CopyToAsync(fs, 65536, ct);
        totalBytes = fs.Length;
    }

    var downloadUrl = $"/api/files/{Uri.EscapeDataString(storedFileName)}";
    var now = DateTimeOffset.UtcNow;

    var fileLinkPacket = JsonSerializer.Serialize(new
    {
        type = "FILE_LINK",
        room = roomId,
        from = userId,
        fileName = safeOriginalName,
        fileSize = totalBytes,
        url = downloadUrl,
        ts = now
    });
    await broker.PublishToTopicAsync(roomId, fileLinkPacket, ct);

    var historyMarker = $"__FILE_LINK__|{safeOriginalName}|{totalBytes}|{downloadUrl}";
    await batchWriter.EnqueueAsync(
        new ChatMessageRecord(0, roomId, userId, historyMarker, now),
        ct);

    Console.WriteLine($"[대용량 업로드 완료] Node: {nodeId}, Room: {roomId}, File: {safeOriginalName} ({totalBytes} bytes)");

    return Results.Ok(new
    {
        fileName = safeOriginalName,
        fileSize = totalBytes,
        url = downloadUrl
    });
});

app.MapGet("/api/files/{storedFileName}", (string storedFileName) =>
{
    var safeName = Path.GetFileName(storedFileName);
    var fullPath = Path.Combine(uploadRoot, safeName);

    if (!File.Exists(fullPath))
        return Results.NotFound();

    var parts = safeName.Split('_', 3);
    var downloadName = parts.Length == 3 ? parts[2] : safeName;

    return Results.File(
        fullPath,
        contentType: "application/octet-stream",
        fileDownloadName: downloadName,
        enableRangeProcessing: true);
});

app.MapPost("/api/publish/{topic}", async (string topic, JsonElement payload, MultiplexedSessionBroker broker, CancellationToken ct) =>
{
    await broker.PublishToTopicAsync(topic, payload.GetRawText(), ct);
    return Results.Accepted();
});

app.MapGet("/api/rooms/{roomId}/history", async (string roomId, ChatRepository repo, CancellationToken ct) =>
{
    var history = await repo.GetRecentMessagesAsync(roomId, limit: 50, ct);
    return Results.Ok(history);
});

app.MapGet("/health", () => Results.Ok(new { status = "Healthy", transport = "Nerdbank.Streams", nodeId, backplane = backplaneProvider }));

app.Run();

// =========================================================================
// Nerdbank.Streams MultiplexingStream 기반 세션 브로커
// =========================================================================
public sealed class MultiplexedSessionBroker
{
    private readonly ChatRepository _chatRepository;
    private readonly DbBatchWriterWorker _batchWriter;
    private readonly ISessionBackplane _backplane;
    private readonly string _nodeId;

    private readonly ConcurrentDictionary<string, Channel<string>> _localClients = new();
    private readonly ConcurrentDictionary<string, MultiplexingStream> _localSessions = new();
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, byte>> _localTopics = new();

    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        PropertyNameCaseInsensitive = true
    };

    public MultiplexedSessionBroker(
        ChatRepository chatRepository,
        DbBatchWriterWorker batchWriter,
        ISessionBackplane backplane,
        IConfiguration config)
    {
        _chatRepository = chatRepository;
        _batchWriter = batchWriter;
        _backplane = backplane;
        _nodeId = config["NodeId"] ?? Environment.MachineName;

        _backplane.BindLocalDispatcher(HandleBackplaneEventAsync);
    }

    private async Task HandleBackplaneEventAsync(BackplaneEnvelope env)
    {
        switch (env.Kind)
        {
            case BackplaneEnvelopeKind.TopicPublish:
                if (env.PayloadJson is not null && _localTopics.TryGetValue(env.Target, out var subscribers))
                {
                    foreach (var subUserId in subscribers.Keys)
                    {
                        if (_localClients.TryGetValue(subUserId, out var channel))
                        {
                            channel.Writer.TryWrite(env.PayloadJson);
                        }
                    }
                }
                break;

            case BackplaneEnvelopeKind.DirectUserSignal:
                if (env.PayloadJson is not null && _localClients.TryGetValue(env.Target, out var targetChannel))
                {
                    targetChannel.Writer.TryWrite(env.PayloadJson);
                }
                break;

            case BackplaneEnvelopeKind.SmallFileChunk:
                if (env.BinaryPayload is not null && _localTopics.TryGetValue(env.Target, out var fileReceivers))
                {
                    foreach (var memberId in fileReceivers.Keys)
                    {
                        if (_localSessions.TryGetValue(memberId, out var targetMxStream))
                        {
                            _ = SendBinaryPacketToSessionAsync(targetMxStream, env.BinaryPayload);
                        }
                    }
                }
                break;
        }
    }

    // 서버 -> 클라이언트 소용량 파일 전송용 전용 채널("file-down") 개설 및 스트리밍
    private static async Task SendBinaryPacketToSessionAsync(MultiplexingStream mxStream, byte[] fullPacket)
    {
        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            var fileChannel = await mxStream.OfferChannelAsync("file-down", cts.Token);
            await using (fileChannel)
            {
                await fileChannel.Output.WriteAsync(fullPacket, cts.Token);
                await fileChannel.Output.FlushAsync(cts.Token);
                await fileChannel.Output.CompleteAsync();
            }
        }
        catch { /* 끊긴 세션 무시 */ }
    }

    public async Task HandleSessionAsync(string userId, MultiplexingStream mxStream, CancellationToken ct)
    {
        var outboundChannel = Channel.CreateBounded<string>(new BoundedChannelOptions(256)
        {
            FullMode = BoundedChannelFullMode.DropOldest
        });

        _localClients[userId] = outboundChannel;
        _localSessions[userId] = mxStream;
        await _backplane.RegisterUserSessionAsync(userId, _nodeId, ct);

        Console.WriteLine($"[Nerdbank.Streams Connected] Node: {_nodeId} | User: {userId} (로컬 접속자: {_localClients.Count})");

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var token = linkedCts.Token;

        try
        {
            // 1. 서버 -> 클라이언트 실시간 메시지 푸시 전용 채널("server-push") 개설
            var serverPushTask = Task.Run(async () =>
            {
                var pushChannel = await mxStream.OfferChannelAsync("server-push", token);
                await using (pushChannel)
                {
                    await using var writer = new StreamWriter(pushChannel.Output.AsStream(), Encoding.UTF8) { AutoFlush = true };
                    await foreach (var message in outboundChannel.Reader.ReadAllAsync(token))
                    {
                        await writer.WriteLineAsync(message);
                    }
                }
            }, token);

            // 2. 클라이언트가 요청하는 다중 채널("chat", "file-up") 수락 및 이름 기반 즉시 라우팅
            var clientChannelAcceptTask = Task.Run(async () =>
            {
                while (!token.IsCancellationRequested)
                {
                    var channel = await mxStream.AcceptChannelAsync(token);

                    if (channel.Name == "chat")
                    {
                        _ = ProcessChatChannelAsync(userId, channel, token);
                    }
                    else if (channel.Name == "file-up")
                    {
                        _ = RelayIncomingFileChannelAsync(userId, channel, token);
                    }
                    else
                    {
                        channel.Dispose();
                    }
                }
            }, token);

            // 3. 애플리케이션 레벨 하트비트
            var heartbeatTask = Task.Run(async () =>
            {
                using var timer = new PeriodicTimer(TimeSpan.FromSeconds(20));
                while (await timer.WaitForNextTickAsync(token))
                {
                    outboundChannel.Writer.TryWrite("{"type":"PING"}");
                }
            }, token);

            await Task.WhenAny(serverPushTask, clientChannelAcceptTask, heartbeatTask, mxStream.Completion);
        }
        catch (OperationCanceledException) { }
        finally
        {
            linkedCts.Cancel();
            _localClients.TryRemove(userId, out _);
            _localSessions.TryRemove(userId, out _);
            await _backplane.UnregisterUserSessionAsync(userId, _nodeId, CancellationToken.None);

            foreach (var kvp in _localTopics)
            {
                if (kvp.Value.TryRemove(userId, out _))
                {
                    await _backplane.RemoveRoomMemberAsync(kvp.Key, userId, CancellationToken.None);
                }
            }

            Console.WriteLine($"[Nerdbank.Streams Disconnected] Node: {_nodeId} | User: {userId}");
        }
    }

    private async Task ProcessChatChannelAsync(string userId, MultiplexingStream.Channel channel, CancellationToken ct)
    {
        await using (channel)
        {
            var reader = channel.Input;
            await using var writer = new StreamWriter(channel.Output.AsStream(), Encoding.UTF8) { AutoFlush = true };

            while (!ct.IsCancellationRequested)
            {
                ReadResult result = await reader.ReadAsync(ct);
                ReadOnlySequence<byte> buffer = result.Buffer;

                while (TryReadLine(ref buffer, out string? line))
                {
                    if (string.IsNullOrWhiteSpace(line)) continue;

                    var msg = JsonSerializer.Deserialize<ControlEnvelope>(line, JsonOpts);
                    if (msg is null) continue;

                    switch (msg.Type?.ToUpperInvariant())
                    {
                        case "PING":
                            break;

                        case "SUBSCRIBE":
                            {
                                var subs = _localTopics.GetOrAdd(msg.Target, _ => new ConcurrentDictionary<string, byte>());
                                subs[userId] = 1;
                                await _backplane.AddRoomMemberAsync(msg.Target, userId, ct);

                                var recentMessages = await _chatRepository.GetRecentMessagesAsync(msg.Target, limit: 50, ct);
                                var historyPacket = JsonSerializer.Serialize(new
                                {
                                    type = "HISTORY",
                                    room = msg.Target,
                                    messages = recentMessages.Select(m => new
                                    {
                                        id = m.Id,
                                        from = m.SenderId,
                                        data = m.Message,
                                        ts = m.CreatedAt
                                    })
                                });

                                await writer.WriteLineAsync(historyPacket);
                                break;
                            }

                        case "CHAT":
                            {
                                var now = DateTimeOffset.UtcNow;
                                var chatJson = JsonSerializer.Serialize(new
                                {
                                    type = "CHAT",
                                    room = msg.Target,
                                    from = userId,
                                    node = _nodeId,
                                    data = msg.Data,
                                    ts = now
                                });

                                await PublishToTopicAsync(msg.Target, chatJson, ct);

                                await _batchWriter.EnqueueAsync(
                                    new ChatMessageRecord(0, msg.Target, userId, msg.Data, now),
                                    ct);
                                break;
                            }

                        case "WEBRTC_SIGNAL":
                            {
                                var signalJson = JsonSerializer.Serialize(new
                                {
                                    type = "WEBRTC_SIGNAL",
                                    from = userId,
                                    data = msg.Data
                                });
                                await _backplane.SendToUserAsync(msg.Target, signalJson, ct);
                                break;
                            }
                    }
                }

                reader.AdvanceTo(buffer.Start, buffer.End);
                if (result.IsCompleted) break;
            }
        }
    }

    private static bool TryReadLine(ref ReadOnlySequence<byte> buffer, out string? line)
    {
        SequencePosition? position = buffer.PositionOf((byte)'\n');
        if (position is null)
        {
            line = null;
            return false;
        }

        line = Encoding.UTF8.GetString(buffer.Slice(0, position.Value)).TrimEnd('\r');
        buffer = buffer.Slice(buffer.GetPosition(1, position.Value));
        return true;
    }

    public Task PublishToTopicAsync(string topic, string rawJson, CancellationToken ct = default)
        => _backplane.PublishToTopicAsync(topic, rawJson, ct);

    private static async Task<byte[]?> ReadExactBytesAsync(PipeReader reader, int length, CancellationToken token)
    {
        var resultBuffer = new byte[length];
        int offset = 0;

        while (offset < length)
        {
            ReadResult result = await reader.ReadAsync(token);
            ReadOnlySequence<byte> buffer = result.Buffer;

            if (buffer.IsEmpty && result.IsCompleted)
                return null;

            int toCopy = (int)Math.Min(buffer.Length, length - offset);
            buffer.Slice(0, toCopy).CopyTo(resultBuffer.AsSpan(offset, toCopy));
            offset += toCopy;

            reader.AdvanceTo(buffer.GetPosition(toCopy));
        }

        return resultBuffer;
    }

    // Nerdbank.Streams Sequence<byte>를 활용한 LOH(Large Object Heap) 회피형 파일 릴레이
    private async Task RelayIncomingFileChannelAsync(string senderId, MultiplexingStream.Channel inboundChannel, CancellationToken token)
    {
        await using (inboundChannel)
        {
            var reader = inboundChannel.Input;

            var lenBuf = await ReadExactBytesAsync(reader, 4, token);
            if (lenBuf is null) return;

            int metaLen = BinaryPrimitives.ReadInt32BigEndian(lenBuf);
            if (metaLen <= 0 || metaLen > 16_384) return;

            var metaBuf = await ReadExactBytesAsync(reader, metaLen, token);
            if (metaBuf is null) return;

            var meta = JsonSerializer.Deserialize<FileMetaEnvelope>(metaBuf, JsonOpts);
            if (meta is null || string.IsNullOrEmpty(meta.RoomId)) return;

            // ArrayPool 기반 Sequence<byte>로 버퍼 재사용 (MemoryStream LOH 할당 방지)
            using var seq = new Sequence<byte>(ArrayPool<byte>.Shared);
            seq.Write(lenBuf);
            seq.Write(metaBuf);

            while (true)
            {
                ReadResult readResult = await reader.ReadAsync(token);
                ReadOnlySequence<byte> buffer = readResult.Buffer;

                if (!buffer.IsEmpty)
                {
                    foreach (ReadOnlyMemory<byte> segment in buffer)
                    {
                        seq.Write(segment.Span);
                    }
                }

                reader.AdvanceTo(buffer.End);
                if (readResult.IsCompleted) break;
            }

            await _backplane.RelaySmallFilePacketAsync(meta.RoomId, seq.AsReadOnlySequence.ToArray(), token);
            Console.WriteLine($"[소용량 Nerdbank 채널 릴레이] Node: {_nodeId}, Room: {meta.RoomId}, File: {meta.FileName}");
        }
    }
}

public record ControlEnvelope(string Type, string Target, string Data);
public record FileMetaEnvelope(string Type, string RoomId, string From, string FileName, long FileSize, string MimeType);

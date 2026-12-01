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

    await broker.HandleSessionAsync(clientId, webSocket, context.RequestAborted);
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

    private readonly ConcurrentDictionary<string, Channel<ArraySegment<byte>>> _localClients = new();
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

    private Task HandleBackplaneEventAsync(BackplaneEnvelope env)
    {
        switch (env.Kind)
        {
            case BackplaneEnvelopeKind.TopicPublish:
                if (env.PayloadJson is not null && _localTopics.TryGetValue(env.Target, out var subscribers))
                {
                    // 프레임 포맷: [ChannelType: 0x01(JSON)][UTF8 JSON Bytes]
                    var jsonBytes = Encoding.UTF8.GetBytes(env.PayloadJson);
                    var frame = new byte[1 + jsonBytes.Length];
                    frame[0] = 0x01;
                    jsonBytes.CopyTo(frame, 1);

                    foreach (var subUserId in subscribers.Keys)
                    {
                        if (_localClients.TryGetValue(subUserId, out var channel))
                        {
                            channel.Writer.TryWrite(new ArraySegment<byte>(frame));
                        }
                    }
                }
                break;

            case BackplaneEnvelopeKind.DirectUserSignal:
                if (env.PayloadJson is not null && _localClients.TryGetValue(env.Target, out var targetChannel))
                {
                    var jsonBytes = Encoding.UTF8.GetBytes(env.PayloadJson);
                    var frame = new byte[1 + jsonBytes.Length];
                    frame[0] = 0x01;
                    jsonBytes.CopyTo(frame, 1);
                    targetChannel.Writer.TryWrite(new ArraySegment<byte>(frame));
                }
                break;

            case BackplaneEnvelopeKind.SmallFileChunk:
                if (env.BinaryPayload is not null && _localTopics.TryGetValue(env.Target, out var fileReceivers))
                {
                    // 프레임 포맷: [ChannelType: 0x02(FILE)][4B MetaLen][Meta][FileBytes]
                    var frame = new byte[1 + env.BinaryPayload.Length];
                    frame[0] = 0x02;
                    env.BinaryPayload.CopyTo(frame, 1);

                    foreach (var memberId in fileReceivers.Keys)
                    {
                        if (_localClients.TryGetValue(memberId, out var channel))
                        {
                            channel.Writer.TryWrite(new ArraySegment<byte>(frame));
                        }
                    }
                }
                break;
        }
        return Task.CompletedTask;
    }

    public async Task HandleSessionAsync(string userId, WebSocket webSocket, CancellationToken ct)
    {
        var outboundChannel = Channel.CreateBounded<ArraySegment<byte>>(new BoundedChannelOptions(512)
        {
            FullMode = BoundedChannelFullMode.DropOldest
        });

        _localClients[userId] = outboundChannel;
        await _backplane.RegisterUserSessionAsync(userId, _nodeId, ct);

        Console.WriteLine($"[Nerdbank.Streams Connected] Node: {_nodeId} | User: {userId} (로컬 접속자: {_localClients.Count})");

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var token = linkedCts.Token;

        try
        {
            // 1. 서버 -> 클라이언트 다중 채널 송신 루프
            var sendTask = Task.Run(async () =>
            {
                await foreach (var frame in outboundChannel.Reader.ReadAllAsync(token))
                {
                    if (webSocket.State != WebSocketState.Open) break;
                    await webSocket.SendAsync(frame, WebSocketMessageType.Binary, endOfMessage: true, token);
                }
            }, token);

            // 2. 클라이언트 -> 서버 수신 루프 (Nerdbank.Streams Sequence<byte>로 메시지 조립)
            var receiveTask = Task.Run(async () =>
            {
                using var msgSequence = new Sequence<byte>(ArrayPool<byte>.Shared);

                while (!token.IsCancellationRequested && webSocket.State == WebSocketState.Open)
                {
                    var memory = msgSequence.GetMemory(8192);
                    var result = await webSocket.ReceiveAsync(memory, token);

                    if (result.MessageType == WebSocketMessageType.Close)
                        break;

                    msgSequence.Advance(result.Count);

                    if (result.EndOfMessage)
                    {
                        await ProcessIncomingFrameAsync(userId, msgSequence.AsReadOnlySequence, outboundChannel, token);
                        msgSequence.Reset();
                    }
                }
            }, token);

            // 3. 하트비트 루프
            var heartbeatTask = Task.Run(async () =>
            {
                using var timer = new PeriodicTimer(TimeSpan.FromSeconds(20));
                var pingFrame = new ArraySegment<byte>(new byte[] { 0x01 }.Concat(Encoding.UTF8.GetBytes("{\"type\":\"PING\"}")).ToArray());
                while (await timer.WaitForNextTickAsync(token))
                {
                    outboundChannel.Writer.TryWrite(pingFrame);
                }
            }, token);

            await Task.WhenAny(sendTask, receiveTask, heartbeatTask);
        }
        catch (OperationCanceledException) { }
        catch (WebSocketException) { }
        finally
        {
            linkedCts.Cancel();
            _localClients.TryRemove(userId, out _);
            await _backplane.UnregisterUserSessionAsync(userId, _nodeId, CancellationToken.None);

            foreach (var kvp in _localTopics)
            {
                if (kvp.Value.TryRemove(userId, out _))
                {
                    await _backplane.RemoveRoomMemberAsync(kvp.Key, userId, CancellationToken.None);
                }
            }

            if (webSocket.State is WebSocketState.Open or WebSocketState.CloseReceived)
            {
                try { await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "Closed", CancellationToken.None); } catch { }
            }

            Console.WriteLine($"[Nerdbank.Streams Disconnected] Node: {_nodeId} | User: {userId}");
        }
    }

    private async Task ProcessIncomingFrameAsync(
        string userId,
        ReadOnlySequence<byte> frame,
        Channel<ArraySegment<byte>> outboundChannel,
        CancellationToken ct)
    {
        if (frame.IsEmpty) return;

        byte channelType = frame.FirstSpan[0];
        var payload = frame.Slice(1);

        // 채널 0x01: 제어 및 채팅 JSON 채널
        if (channelType == 0x01)
        {
            var jsonStr = Encoding.UTF8.GetString(payload);
            var msg = JsonSerializer.Deserialize<ControlEnvelope>(jsonStr, JsonOpts);
            if (msg is null) return;

            switch (msg.Type?.ToUpperInvariant())
            {
                case "PING":
                    break;

                case "SUBSCRIBE":
                    {
                        var subs = _localTopics.GetOrAdd(msg.Target, _ => new ConcurrentDictionary<string, byte>());
                        subs[userId] = 1;
                        await _backplane.AddRoomMemberAsync(msg.Target, userId, ct);

                        try
                        {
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

                            var hBytes = Encoding.UTF8.GetBytes(historyPacket);
                            var outFrame = new byte[1 + hBytes.Length];
                            outFrame[0] = 0x01;
                            hBytes.CopyTo(outFrame, 1);
                            outboundChannel.Writer.TryWrite(new ArraySegment<byte>(outFrame));
                        }
                        catch (Exception ex)
                        {
                            Console.WriteLine($"[경고] DB 이력 조회 건너뜀: {ex.Message}");
                        }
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
                        await _batchWriter.EnqueueAsync(new ChatMessageRecord(0, msg.Target, userId, msg.Data, now), ct);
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
        // 채널 0x02: 소용량 파일 바이너리 채널 ([4B MetaLen][MetaJson][Binary])
        else if (channelType == 0x02)
        {
            if (payload.Length < 4) return;

            Span<byte> lenSpan = stackalloc byte[4];
            payload.Slice(0, 4).CopyTo(lenSpan);
            int metaLen = BinaryPrimitives.ReadInt32BigEndian(lenSpan);
            if (metaLen <= 0 || metaLen > 16_384 || payload.Length < 4 + metaLen) return;

            var metaJson = Encoding.UTF8.GetString(payload.Slice(4, metaLen));
            var meta = JsonSerializer.Deserialize<FileMetaEnvelope>(metaJson, JsonOpts);
            if (meta is null || string.IsNullOrEmpty(meta.RoomId)) return;

            await _backplane.RelaySmallFilePacketAsync(meta.RoomId, payload.ToArray(), ct);
            Console.WriteLine($"[소용량 파일 채널 릴레이] Node: {_nodeId}, Room: {meta.RoomId}, File: {meta.FileName}");
        }
    }

    public Task PublishToTopicAsync(string topic, string rawJson, CancellationToken ct = default)
        => _backplane.PublishToTopicAsync(topic, rawJson, ct);
}

public record ControlEnvelope(string Type, string Target, string Data);
public record FileMetaEnvelope(string Type, string RoomId, string From, string FileName, long FileSize, string MimeType);
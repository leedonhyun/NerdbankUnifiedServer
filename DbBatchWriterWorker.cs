using System.Threading.Channels;

namespace NerdbankUnifiedServer;

public sealed class DbBatchWriterWorker : BackgroundService
{
    private readonly Channel<ChatMessageRecord> _channel;
    private readonly ChatRepository _repo;
    private readonly ILogger<DbBatchWriterWorker> _logger;

    public DbBatchWriterWorker(ChatRepository repo, ILogger<DbBatchWriterWorker> logger)
    {
        _repo = repo;
        _logger = logger;
        _channel = Channel.CreateBounded<ChatMessageRecord>(new BoundedChannelOptions(50_000)
        {
            FullMode = BoundedChannelFullMode.Wait
        });
    }

    public ValueTask EnqueueAsync(ChatMessageRecord record, CancellationToken ct = default)
        => _channel.Writer.WriteAsync(record, ct);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var buffer = new List<ChatMessageRecord>(256);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (!await _channel.Reader.WaitToReadAsync(stoppingToken))
                    break;

                while (buffer.Count < 256 && _channel.Reader.TryRead(out var item))
                {
                    buffer.Add(item);
                }

                if (buffer.Count > 0)
                {
                    await _repo.BulkInsertAsync(buffer, stoppingToken);
                    buffer.Clear();
                }
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "[DbBatchWriter] 배치 저장 오류");
                buffer.Clear();
                await Task.Delay(1000, stoppingToken);
            }
        }
    }
}

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using MRedisCache.Redis;
using StackExchange.Redis;

namespace MRedisCache.Internal
{
    /// <summary>
    /// 写泵中的单个待刷项。载荷在业务线程入队时已序列化，保证是写入时刻的快照。
    /// Completion 仅在 WaitForL2 模式下存在，由写泵线程完成。
    /// </summary>
    internal sealed class L2WriteItem
    {
        public L2WriteItem(
            ICacheTable table,
            string id,
            CacheEnvelope envelope,
            PendingKind kind,
            TaskCompletionSource<CacheWriteResult>? completion)
        {
            Table = table;
            Id = id;
            Envelope = envelope;
            Kind = kind;
            Completion = completion;
        }

        /// <summary>所属实体表，提供 key/脚本/channel 与完成回调。</summary>
        public ICacheTable Table { get; }

        /// <summary>业务主键。</summary>
        public string Id { get; }

        /// <summary>写入时刻的信封（版本 + 载荷 + 是否删除）。</summary>
        public CacheEnvelope Envelope { get; }

        /// <summary>Dirty=正常写（需 ZADD dirty/广播）；Backfill=DB 回填（不标脏/不广播）。</summary>
        public PendingKind Kind { get; }

        /// <summary>WaitForL2 模式下等待结果的 TCS；MemoryOnly 模式为 null。</summary>
        public TaskCompletionSource<CacheWriteResult>? Completion { get; }

        /// <summary>待刷 map 的 key；同一实体同一主键只保留最高版本。</summary>
        public (string Entity, string Id) MapKey => (Table.EntityName, Id);
    }

    /// <summary>
    /// L2 异步写泵：同 key 合并（只保留最高版本），批量 EVALSHA，失败回退重试。
    /// 默认 MemoryOnly：业务线程只写 L1，这里尽快刷 L2。
    /// </summary>
    internal sealed class L2WritePump : IDisposable
    {
        /// <summary>Redis 访问入口：执行 Lua、读取连接/健康状态。</summary>
        private readonly RedisHub _hub;

        /// <summary>写泵配置快照（Mode、批量、超时、退避、pending 上限）。</summary>
        private readonly L2WriteOptions _options;

        /// <summary>日志门面：记录批量失败、回退、关闭未刷完等事件。</summary>
        private readonly CacheLog _log;

        /// <summary>指标：写尝试/成功/被拒/失败、pending 水位。</summary>
        private readonly CacheMetrics _metrics;

        /// <summary>L2 健康状态：写成功/失败上报，驱动读路径降级。</summary>
        private readonly L2Health _health;

        /// <summary>
        /// 待刷 L2 的 map：key=(实体名,主键)。同一 key 的多次写在这里合并，
        /// 只保留最高版本，因此 1 秒 100 次写不会产生 100 个 Redis 请求。
        /// </summary>
        private readonly ConcurrentDictionary<(string Entity, string Id), L2WriteItem> _pending =
            new ConcurrentDictionary<(string, string), L2WriteItem>();

        /// <summary>二值信号：已有待处理信号时重复 Release 会抛 SemaphoreFullException，直接忽略。</summary>
        private readonly SemaphoreSlim _signal = new SemaphoreSlim(0, 1);

        /// <summary>写泵循环取消源；StopAsync/Dispose 时 Cancel，使等待与重试延迟尽快退出。</summary>
        private readonly CancellationTokenSource _cts = new CancellationTokenSource();

        /// <summary>退避抖动随机数；Random 非线程安全，使用处加锁。</summary>
        private readonly Random _jitter = new Random(Environment.TickCount);

        /// <summary>
        /// 写泵后台任务。Start 时创建；非 null 表示已启动，用于幂等 Start；
        /// StopAsync 时等待它退出，确保 drain 完成后再释放信号量。
        /// </summary>
        private Task? _loop;

        /// <summary>
        /// 是否接收入队。StopAsync 时置 false：新写返回 ShuttingDown，
        /// 已在 pending 中的 key 仍会继续 drain。
        /// </summary>
        private volatile bool _accepting = true;

        /// <summary>
        /// 停止请求标记。置 true 后循环不再无限等待信号，
        /// 在 pending 清空后退出；Redis 不可用时由 StopAsync 的取消兜底。
        /// </summary>
        private volatile bool _stopRequested;

        /// <summary>
        /// 连续失败次数，用于指数退避（base * 2^n，封顶 Max）。
        /// 任一批次完全成功后清零；部分失败时保持递增。
        /// </summary>
        private int _consecutiveFailures;

        /// <summary>
        /// Dispose 幂等标记：0=未释放，1=已释放。
        /// 用 Interlocked.Exchange 保证信号量/CTS 只释放一次。
        /// </summary>
        private int _disposed;

        public L2WritePump(
            RedisHub hub,
            MRedisCacheOptions options,
            CacheLog log,
            CacheMetrics metrics,
            L2Health health)
        {
            _hub = hub;
            _options = options.L2Write;
            _log = log;
            _metrics = metrics;
            _health = health;
        }

        /// <summary>当前待刷 L2 的 key 数（唯一 key，不是写入次数）。</summary>
        public int PendingCount => _pending.Count;

        /// <summary>启动唯一消费者（幂等）。</summary>
        public void Start()
        {
            if (_loop != null)
            {
                return;
            }

            _loop = Task.Run(() => RunAsync(_cts.Token));
        }

        /// <summary>
        /// 是否还能接收入队。达到 MaxPendingKeys 后只允许已在 map 中的 key 继续更新，
        /// 新 key 会被拒绝，避免 L2 长时间不可用时内存无限增长。
        /// </summary>
        public bool CanAccept(ICacheTable table, string id)
        {
            if (!_accepting)
            {
                return false;
            }

            return _pending.Count < _options.MaxPendingKeys
                   || _pending.ContainsKey((table.EntityName, id));
        }

        /// <summary>
        /// 入队一次 L2 写。
        /// 同 key 已存在待刷项时：新版本更高则替换旧项并把旧 TCS 标 Superseded；
        /// 否则保留旧项并把新 TCS 标 Superseded。
        /// </summary>
        public bool Enqueue(
            ICacheTable table,
            string id,
            CacheEnvelope envelope,
            PendingKind kind,
            TaskCompletionSource<CacheWriteResult>? completion = null)
        {
            if (!_accepting)
            {
                completion?.TrySetResult(CacheWriteResult.ShuttingDown);
                return false;
            }

            var key = (table.EntityName, id);
            if (!CanAccept(table, id))
            {
                completion?.TrySetResult(CacheWriteResult.Rejected);
                return false;
            }

            var item = new L2WriteItem(table, id, envelope, kind, completion);
            _pending.AddOrUpdate(
                key,
                item,
                (_, existing) =>
                {
                    if (item.Envelope.Version > existing.Envelope.Version)
                    {
                        existing.Completion?.TrySetResult(CacheWriteResult.Superseded);
                        return item;
                    }

                    item.Completion?.TrySetResult(CacheWriteResult.Superseded);
                    return existing;
                });

            _metrics.SetPendingKeys(_pending.Count);
            Signal();
            return true;
        }

        /// <summary>
        /// 停止写泵：先拒绝新入队，再给 draining 留 timeoutMs；
        /// 超时后取消后台循环，剩余待刷项以 AcceptedLocalOnly 完成，避免 WaitForL2 调用方永久悬挂。
        /// </summary>
        public async Task StopAsync(int timeoutMs)
        {
            _accepting = false;
            _stopRequested = true;
            Signal();

            var loop = _loop;
            if (loop != null)
            {
                try
                {
                    await AsyncCompat.WaitAsync(loop, timeoutMs, CancellationToken.None).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                    _log.Warn("L2 write pump drain timed out; pending keys will be dropped from L2 queue.");
                }
                catch (Exception ex)
                {
                    _log.Warn("L2 write pump stopped with error.", ex);
                }
            }

            try
            {
                _cts.Cancel();
            }
            catch
            {
                // ignore
            }

            if (loop != null)
            {
                try
                {
                    await AsyncCompat.WaitAsync(loop, 1000, CancellationToken.None).ConfigureAwait(false);
                }
                catch
                {
                    // ignore
                }
            }

            CompleteRemaining();
        }

        /// <summary>关闭时强制清空待刷项，并告警未刷到 L2 的 key 数。</summary>
        private void CompleteRemaining()
        {
            var dropped = 0;
            foreach (var pair in _pending)
            {
                if (_pending.TryRemove(pair.Key, out var item))
                {
                    dropped++;
                    item.Completion?.TrySetResult(CacheWriteResult.AcceptedLocalOnly);
                }
            }

            _metrics.SetPendingKeys(_pending.Count);
            if (dropped > 0)
            {
                _log.Alarm("L2 write pump stopped with " + dropped + " pending keys not flushed to L2.");
            }
        }

        /// <summary>唤醒写泵；二值信号重复释放直接忽略。</summary>
        private void Signal()
        {
            try
            {
                _signal.Release();
            }
            catch (SemaphoreFullException)
            {
                // 已经有一个待处理信号，无需重复。
            }
            catch (ObjectDisposedException)
            {
                // 关闭过程中。
            }
        }

        /// <summary>
        /// 写泵主循环：等待信号 → 短自旋合并突发写 → 取一批 → 批量执行 Lua → 失败回退重试。
        /// 空闲时最多每 waitMs 醒一次，不做忙等；收到信号时立即被唤醒。
        /// </summary>
        private async Task RunAsync(CancellationToken cancellationToken)
        {
            var waitMs = Math.Max(1, _options.BatchWindowMicros / 1000);

            while (!cancellationToken.IsCancellationRequested)
            {
                if (_stopRequested && _pending.IsEmpty)
                {
                    break;
                }

                try
                {
                    await _signal.WaitAsync(waitMs, cancellationToken).ConfigureAwait(false);

                    if (_pending.IsEmpty)
                    {
                        continue;
                    }

                    // 用短自旋合并突发写；避免 Task.Delay 在 Windows 上被 15.6ms 定时器分辨率放大。
                    if (_options.BatchWindowMicros > 0)
                    {
                        var spinUntil = Stopwatch.GetTimestamp()
                                        + (long)((double)_options.BatchWindowMicros
                                                 * Stopwatch.Frequency
                                                 / 1_000_000.0);

                        while (Stopwatch.GetTimestamp() < spinUntil
                               && _pending.Count < _options.BatchSize
                               && !cancellationToken.IsCancellationRequested)
                        {
                            Thread.SpinWait(40);
                        }
                    }

                    var batch = DrainBatch();
                    if (batch.Count == 0)
                    {
                        continue;
                    }

                    await ExecuteBatchAsync(batch, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _log.Error("L2 write pump loop error.", ex);
                }
            }
        }

        /// <summary>
        /// 从 map 摘一批待刷项。并发 Enqueue 可能替换掉枚举到的旧项，
        /// TryRemove 拿到的是当前最新项；旧项的 TCS 已在合并时完成。
        /// </summary>
        private List<L2WriteItem> DrainBatch()
        {
            var batch = new List<L2WriteItem>(_options.BatchSize);
            foreach (var pair in _pending)
            {
                if (batch.Count >= _options.BatchSize)
                {
                    break;
                }

                if (_pending.TryRemove(pair.Key, out var item))
                {
                    batch.Add(item);
                }
            }

            _metrics.SetPendingKeys(_pending.Count);
            return batch;
        }

        /// <summary>
        /// 执行一批 Lua。使用 IBatch 把多个 EVALSHA 合并到一次网络往返；
        /// 每个 item 独立判定“成功 / 版本被拒 / 失败”，单条失败只回退该条，不影响同批其他 key。
        /// 返回 0 表示 L2 已有更高版本：回拉 L2 修正 L1，并把 TCS 标 Superseded。
        /// </summary>
        private async Task ExecuteBatchAsync(List<L2WriteItem> items, CancellationToken cancellationToken)
        {
            _metrics.AddL2WriteAttempts(items.Count);

            var nowScore = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            var db = _hub.Database;
            var batch = db.CreateBatch();
            var operations = new List<(L2WriteItem Item, Task<RedisResult> Task)>(items.Count);

            try
            {
                foreach (var item in items)
                {
                    var versionText = item.Envelope.Version.ToString(CultureInfo.InvariantCulture);
                    var dataKey = item.Table.DataKey(item.Id);

                    if (item.Kind == PendingKind.Dirty)
                    {
                        var message = CacheMessageCodec.Encode(
                            item.Envelope.Delete ? CacheOps.Delete : CacheOps.Upsert,
                            item.Id,
                            item.Envelope.Version);

                        var task = batch.ScriptEvaluateAsync(
                            LuaScripts.SetIfNewer,
                            new
                            {
                                dataKey = dataKey,
                                dirtyKey = item.Table.DirtyKey,
                                version = (RedisValue)versionText,
                                payload = (RedisValue)item.Envelope.Payload,
                                deleteFlag = (RedisValue)(item.Envelope.Delete ? "1" : "0"),
                                dirtyScore = (RedisValue)nowScore,
                                member = (RedisValue)item.Id,
                                channel = (RedisValue)item.Table.Channel,
                                message = (RedisValue)message
                            });

                        operations.Add((item, task));
                    }
                    else
                    {
                        var task = batch.ScriptEvaluateAsync(
                            LuaScripts.Backfill,
                            new
                            {
                                dataKey = dataKey,
                                version = (RedisValue)versionText,
                                payload = (RedisValue)item.Envelope.Payload,
                                deleteFlag = (RedisValue)(item.Envelope.Delete ? "1" : "0")
                            });

                        operations.Add((item, task));
                    }
                }

                batch.Execute();
            }
            catch (Exception ex)
            {
                _hub.ReportFailure(ex);
                _metrics.AddL2WriteFailed(items.Count);
                Requeue(items);
                await BackoffAsync(cancellationToken).ConfigureAwait(false);
                return;
            }

            var failed = new List<L2WriteItem>();
            var succeeded = 0;

            foreach (var operation in operations)
            {
                try
                {
                    var result = await operation.Task.ConfigureAwait(false);
                    var code = result.IsNull ? 0L : (long)result;

                    if (code == 1)
                    {
                        succeeded++;
                        _metrics.IncL2WriteSuccess();
                        operation.Item.Table.OnL2WriteCompleted(operation.Item.Id, operation.Item.Envelope.Version);
                        operation.Item.Completion?.TrySetResult(CacheWriteResult.Accepted);
                    }
                    else
                    {
                        _metrics.IncL2WriteRejected();
                        operation.Item.Table.OnL2WriteRejected(operation.Item.Id, operation.Item.Envelope.Version);
                        operation.Item.Completion?.TrySetResult(CacheWriteResult.Superseded);
                    }
                }
                catch (Exception ex)
                {
                    _metrics.IncL2WriteFailed();
                    failed.Add(operation.Item);
                    if (failed.Count == 1)
                    {
                        _log.Warn("L2 script execution failed; will retry.", ex);
                    }
                }
            }

            if (succeeded > 0)
            {
                _hub.ReportSuccess();
            }

            if (failed.Count > 0)
            {
                _hub.ReportFailure(new InvalidOperationException("L2 batch partially failed: " + failed.Count + "/" + items.Count));
                Requeue(failed);
                await BackoffAsync(cancellationToken).ConfigureAwait(false);
            }
            else
            {
                Interlocked.Exchange(ref _consecutiveFailures, 0);
            }
        }

        /// <summary>
        /// 失败项回退：若 map 中已有更高版本，保留更新项并把失败项 TCS 标 Superseded；
        /// 否则把失败项放回 map，等待下一轮重试。
        /// </summary>
        private void Requeue(List<L2WriteItem> failed)
        {
            foreach (var item in failed)
            {
                var key = item.MapKey;
                _pending.AddOrUpdate(
                    key,
                    item,
                    (_, existing) =>
                    {
                        if (item.Envelope.Version > existing.Envelope.Version)
                        {
                            existing.Completion?.TrySetResult(CacheWriteResult.Superseded);
                            return item;
                        }

                        return existing;
                    });

                if (_pending.TryGetValue(key, out var current) && !ReferenceEquals(current, item))
                {
                    item.Completion?.TrySetResult(CacheWriteResult.Superseded);
                }
            }

            _metrics.SetPendingKeys(_pending.Count);
            Signal();
        }

        /// <summary>指数退避 + 0~49ms 抖动，避免多实例同时重试打爆 Redis。</summary>
        private async Task BackoffAsync(CancellationToken cancellationToken)
        {
            var attempt = Interlocked.Increment(ref _consecutiveFailures);
            var exponent = Math.Min(attempt - 1, 10);
            var delay = Math.Min(
                _options.FailureBackoffBaseMs * (1 << exponent),
                _options.FailureBackoffMaxMs);

            int jitter;
            lock (_jitter)
            {
                jitter = _jitter.Next(0, 50);
            }

            try
            {
                await Task.Delay(delay + jitter, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // ignore
            }
        }

        /// <summary>释放信号与 CTS；调用前应先 StopAsync 完成 drain。</summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            try
            {
                _cts.Cancel();
            }
            catch
            {
                // ignore
            }

            _signal.Dispose();
            _cts.Dispose();
        }
    }

}

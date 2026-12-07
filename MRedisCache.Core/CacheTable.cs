using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using MRedisCache.Internal;
using MRedisCache.Persistence;
using MRedisCache.Redis;
using StackExchange.Redis;

namespace MRedisCache
{
    /// <summary>
    /// 单实体三级缓存。<typeparamref name="T"/> 必须实现 ICacheEntity，并用
    /// [SugarTable] / [SugarColumn(IsPrimaryKey=true)] 标注 DB 映射。
    /// 联合主键：多个主键属性分别标 [CacheKey(Order=...)] 与 IsPrimaryKey，
    /// 库用 CacheKeyCodec 生成可逆 Redis key，并在 DB 路径反解为多列条件。
    /// </summary>
    public sealed class CacheTable<T> : ICacheStore<T>, ICacheTable, IDisposable
        where T : class, ICacheEntity, new()
    {
        /// <summary>客户端入口：提供 Redis/DB/写泵/指标/配置等共享服务。</summary>
        private readonly MRedisCacheClient _client;

        /// <summary>
        /// 实体元数据：表名、主键属性集合、可选 VERSION、编译后的取值/序列化委托。
        /// 单主键或联合主键的统一访问入口。
        /// </summary>
        private readonly EntityMeta<T> _meta;

        /// <summary>进程内 L1：版本 CAS、Pending、TTL/LRU，按实体隔离。</summary>
        private readonly L1Cache<T> _l1;

        /// <summary>实体级 hash tag（含 {}）；数据/脏/死信/channel 共用，保证 Cluster 同 slot。</summary>
        private readonly string _tag;

        /// <summary>{tag}:data: 前缀，拼接主键（或联合主键编码）得到数据 HASH key。</summary>
        private readonly string _dataPrefix;

        /// <summary>脏 key ZSET：member=主键/联合 key，score=入脏或下次处理时间(ms)。</summary>
        private readonly RedisKey _dirtyKey;

        /// <summary>死信 ZSET：member=主键/联合 key@版本，人工排查/重放。</summary>
        private readonly RedisKey _deadKey;

        /// <summary>实体级 sharded pub/sub channel，与数据 key 同 slot。</summary>
        private readonly string _channel;

        /// <summary>single-flight：同 key 并发 miss 只触发一次 L2/L3 回源。</summary>
        private readonly ConcurrentDictionary<string, Lazy<Task<CacheEnvelope?>>> _singleFlight =
            new ConcurrentDictionary<string, Lazy<Task<CacheEnvelope?>>>();

        /// <summary>回拉队列：订阅回调只入队，后台批量 HGETALL，避免阻塞 pub/sub 线程。</summary>
        private readonly Channel<string> _refreshQueue;

        /// <summary>每个待回拉 key 的最高消息版本；-1 表示强制回拉。</summary>
        private readonly ConcurrentDictionary<string, long> _refreshVersions =
            new ConcurrentDictionary<string, long>();

        /// <summary>落库重试状态（Leader 线程使用）：尝试次数 + 上次处理的 dirty score。</summary>
        private readonly ConcurrentDictionary<string, RetryState> _retryStates =
            new ConcurrentDictionary<string, RetryState>();

        /// <summary>回拉循环取消源；实体表 Dispose 时 Cancel，停止后台 HGETALL。</summary>
        private readonly CancellationTokenSource _refreshCts = new CancellationTokenSource();

        /// <summary>
        /// pub/sub 回调委托。保存引用用于 Dispose 时精确取消订阅；
        /// Redis 未启用时为 null。
        /// </summary>
        private readonly Action<RedisChannel, RedisValue>? _pubSubHandler;

        /// <summary>
        /// 回拉后台任务。Redis 启用时创建；负责批量 HGETALL 并应用 L1。
        /// 不等待其完成即可 Dispose（进程关闭时由取消源收敛）。
        /// </summary>
        private Task? _refreshLoop;

        /// <summary>
        /// Dispose 幂等标记：0=未释放，1=已释放。
        /// 用 Interlocked.Exchange 保证取消订阅/停止回拉只执行一次。
        /// </summary>
        private int _disposed;

        /// <summary>
        /// 构造函数：
        /// 1) 解析实体元数据与实体级 hash tag（同一实体的 data/dirty/dead/channel 同 slot）；
        /// 2) 创建 L1 与回拉队列；
        /// 3) Redis 可用时订阅该实体的 sharded channel，并启动回拉循环。
        /// </summary>
        internal CacheTable(MRedisCacheClient client)
        {
            _client = client;
            _meta = EntityMeta.Get<T>();
            _l1 = new L1Cache<T>(client.Options.L1);
            _tag = client.KeySpace.GetTag(_meta.EntityName);
            _dataPrefix = _tag + ":data:";
            _dirtyKey = KeySpace.DirtyKey(_tag);
            _deadKey = KeySpace.DeadKey(_tag);
            _channel = KeySpace.Channel(_tag);

            var channelOptions = new BoundedChannelOptions(client.Options.PubSub.RefreshQueueCapacity)
            {
                SingleReader = true,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.Wait
            };
            _refreshQueue = Channel.CreateBounded<string>(channelOptions);

            if (client.Redis.Enabled)
            {
                _pubSubHandler = OnPubSubMessage;
                client.Redis.Subscribe(_channel, _pubSubHandler);
                _refreshLoop = Task.Run(() => RefreshLoopAsync(_refreshCts.Token));
                _ = RegisterEntityAsync();
            }
        }

        /// <summary>实体名（默认取 SugarTable 表名，其次类型名）。</summary>
        public string EntityName => _meta.EntityName;

        /// <summary>当前 L1 条目数（含 tombstone）。</summary>
        public int LocalCount => _l1.Count;

        /// <summary>
        /// 同步读取：L1 → L2 → L3，L3 命中后回填 L1/L2。未找到返回 null。
        /// 内部异步实现使用 ConfigureAwait(false)，不会捕获调用方同步上下文。
        /// </summary>
        public T? Get(string id)
        {
            return GetAsync(id, CancellationToken.None).ConfigureAwait(false).GetAwaiter().GetResult();
        }

        /// <summary>
        /// 异步读取：L1 → L2 → L3，L3 命中后回填 L1/L2。未找到返回 null。
        /// L2/L3 异常会降级返回 null（L3 熔断打开时不再查库）。
        /// </summary>
        public async Task<T?> GetAsync(string id, CancellationToken cancellationToken = default)
        {
            ValidateKey(id);

            if (_l1.TryGet(id, out var entry))
            {
                _client.Metrics.IncL1Hit();
                return entry.Envelope.Delete ? null : entry.Value;
            }

            _client.Metrics.IncL1Miss();

            var lazy = _singleFlight.GetOrAdd(
                id,
                key => new Lazy<Task<CacheEnvelope?>>(
                    () => LoadFromLowerAsync(key),
                    LazyThreadSafetyMode.ExecutionAndPublication));

            CacheEnvelope? envelope;
            try
            {
                envelope = await AsyncCompat
                    .WaitAsync(lazy.Value, _client.Options.ReadTimeoutMs, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (TimeoutException ex)
            {
                _client.Log.Warn("Cache read timed out: " + _meta.EntityName + "/" + id, ex);
                return null;
            }
            finally
            {
                _singleFlight.TryRemove(id, out _);
            }

            if (_l1.TryGet(id, out var current))
            {
                return current.Envelope.Delete ? null : current.Value;
            }

            if (envelope == null || envelope.Delete)
            {
                return null;
            }

            try
            {
                return (T?)_meta.Deserialize(envelope.Payload);
            }
            catch (Exception ex)
            {
                _client.Log.Warn("Deserialize failed: " + _meta.EntityName + "/" + id, ex);
                return null;
            }
        }

        /// <summary>同步写入（整实体 upsert）。默认只写 L1 并立即返回。</summary>
        public CacheWriteResult Set(T entity)
        {
            return SetAsync(entity, CancellationToken.None).ConfigureAwait(false).GetAwaiter().GetResult();
        }

        /// <summary>
        /// 整实体 upsert：生成新版本 → 写 L1 → 异步刷 L2。
        /// 默认 MemoryOnly 只写 L1 即返回；WaitForL2 模式最多等待 WriteTimeoutMs。
        /// 返回 Superseded 表示本地/远端已有更高版本；Rejected 表示过载或关闭。
        /// </summary>
        public async Task<CacheWriteResult> SetAsync(T entity, CancellationToken cancellationToken = default)
        {
            if (entity == null)
            {
                throw new ArgumentNullException(nameof(entity));
            }

            if (_client.IsShuttingDown)
            {
                return CacheWriteResult.ShuttingDown;
            }

            var id = _meta.GetKey(entity);
            ValidateKey(id);

            var pump = _client.WritePump;
            if (_client.Redis.Enabled)
            {
                if (pump == null)
                {
                    return CacheWriteResult.Rejected;
                }

                if (!pump.CanAccept(this, id))
                {
                    return CacheWriteResult.Rejected;
                }
            }

            var version = _client.VersionGenerator.Next();
            if (_meta.HasVersion)
            {
                _meta.SetVersion(entity, version);
            }

            var payload = _meta.Serialize(entity);
            var envelope = new CacheEnvelope(version, false, payload);

            if (!_l1.SetLocal(id, entity, envelope, PendingKind.Dirty))
            {
                _client.Log.Warn("Local write superseded: " + _meta.EntityName + "/" + id);
                return CacheWriteResult.Superseded;
            }

            if (!_client.Redis.Enabled || pump == null)
            {
                return CacheWriteResult.Accepted;
            }

            TaskCompletionSource<CacheWriteResult>? completion = null;
            if (_client.Options.L2Write.Mode == L2WriteMode.WaitForL2)
            {
                completion = new TaskCompletionSource<CacheWriteResult>(
                    TaskCreationOptions.RunContinuationsAsynchronously);
            }

            if (!pump.Enqueue(this, id, envelope, PendingKind.Dirty, completion))
            {
                _client.Log.Alarm("L2 write enqueue failed after L1 write: " + _meta.EntityName + "/" + id);
                return _client.IsShuttingDown
                    ? CacheWriteResult.ShuttingDown
                    : CacheWriteResult.Rejected;
            }

            if (completion == null)
            {
                return CacheWriteResult.Accepted;
            }

            try
            {
                return await AsyncCompat
                    .WaitAsync(completion.Task, _client.Options.L2Write.WriteTimeoutMs, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                return CacheWriteResult.AcceptedLocalOnly;
            }
        }

        /// <summary>同步删除：写 L1 tombstone 并异步刷 L2，最终由 Leader 转 DB DELETE。</summary>
        public CacheWriteResult Remove(string id)
        {
            return RemoveAsync(id, CancellationToken.None).ConfigureAwait(false).GetAwaiter().GetResult();
        }

        /// <summary>
        /// 删除：生成更高版本的 tombstone → 写 L1/L2 → Leader 异步落库删除。
        /// tombstone 会阻止读穿透把已删除数据从 L3 复活。
        /// </summary>
        public async Task<CacheWriteResult> RemoveAsync(string id, CancellationToken cancellationToken = default)
        {
            ValidateKey(id);

            if (_client.IsShuttingDown)
            {
                return CacheWriteResult.ShuttingDown;
            }

            var pump = _client.WritePump;
            if (_client.Redis.Enabled)
            {
                if (pump == null)
                {
                    return CacheWriteResult.Rejected;
                }

                if (!pump.CanAccept(this, id))
                {
                    return CacheWriteResult.Rejected;
                }
            }

            var version = _client.VersionGenerator.Next();
            var envelope = CacheEnvelope.Tombstone(version);

            if (!_l1.SetLocal(id, null, envelope, PendingKind.Dirty))
            {
                _client.Log.Warn("Local delete superseded: " + _meta.EntityName + "/" + id);
                return CacheWriteResult.Superseded;
            }

            if (!_client.Redis.Enabled || pump == null)
            {
                return CacheWriteResult.Accepted;
            }

            TaskCompletionSource<CacheWriteResult>? completion = null;
            if (_client.Options.L2Write.Mode == L2WriteMode.WaitForL2)
            {
                completion = new TaskCompletionSource<CacheWriteResult>(
                    TaskCreationOptions.RunContinuationsAsynchronously);
            }

            if (!pump.Enqueue(this, id, envelope, PendingKind.Dirty, completion))
            {
                _client.Log.Alarm("L2 delete enqueue failed after L1 write: " + _meta.EntityName + "/" + id);
                return _client.IsShuttingDown
                    ? CacheWriteResult.ShuttingDown
                    : CacheWriteResult.Rejected;
            }

            if (completion == null)
            {
                return CacheWriteResult.Accepted;
            }

            try
            {
                return await AsyncCompat
                    .WaitAsync(completion.Task, _client.Options.L2Write.WriteTimeoutMs, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                return CacheWriteResult.AcceptedLocalOnly;
            }
        }

        /// <summary>
        /// 回源加载（single-flight）：L2 命中直接应用；miss 后查 L3，命中则回填 L1 并异步回填 L2。
        /// L2 降级时跳过 L2；L3 熔断打开时直接返回 null。
        /// 返回的 envelope 可能因本地已有更高版本而不同于最终 L1 值。
        /// </summary>
        private async Task<CacheEnvelope?> LoadFromLowerAsync(string id)
        {
            var redis = _client.Redis;

            if (redis.Enabled && !_client.L2Health.IsDegraded)
            {
                try
                {
                    var envelope = await redis.GetEnvelopeAsync(DataKey(id)).ConfigureAwait(false);
                    if (envelope != null)
                    {
                        _client.Metrics.IncL2Hit();
                        ApplyEnvelope(id, envelope);
                        if (_l1.TryGet(id, out var local))
                        {
                            return local.Envelope;
                        }

                        return envelope.Delete ? envelope : null;
                    }

                    _client.Metrics.IncL2Miss();
                }
                catch (Exception ex)
                {
                    redis.ReportFailure(ex);
                }
            }

            if (!_client.Database.Enabled || !_client.L3Breaker.AllowRequest())
            {
                return null;
            }

            _client.Metrics.IncL3Read();
            try
            {
                var keyValues = _meta.ParseKey(id);
                var entity = await _client.Database
                    .GetAsync<T>(keyValues, _meta.KeyProperties, CancellationToken.None)
                    .ConfigureAwait(false);

                if (entity == null)
                {
                    _client.Metrics.IncL3Miss();
                    _client.L3Breaker.ReportSuccess();
                    return null;
                }

                _client.Metrics.IncL3Hit();
                _client.L3Breaker.ReportSuccess();

                var version = _meta.HasVersion ? _meta.GetVersion(entity) : 0L;
                if (_meta.HasVersion)
                {
                    _meta.SetVersion(entity, version);
                }

                var payload = _meta.Serialize(entity);
                var envelope = new CacheEnvelope(version, false, payload);

                _l1.ApplyRemote(id, entity, envelope);

                var pump = _client.WritePump;
                if (redis.Enabled && pump != null)
                {
                    pump.Enqueue(this, id, envelope, PendingKind.Backfill);
                }

                if (_l1.TryGet(id, out var current))
                {
                    return current.Envelope;
                }

                return envelope;
            }
            catch (Exception ex)
            {
                _client.Metrics.IncL3Failure();
                _client.L3Breaker.ReportFailure();
                _client.Log.Warn("L3 read failed: " + _meta.EntityName + "/" + id, ex);
                return null;
            }
        }

        /// <summary>
        /// 把 L2/DB 信封应用到 L1：tombstone 直接落删除标记；
        /// 实体反序列化失败只记日志，不覆盖本地已有值。
        /// </summary>
        private void ApplyEnvelope(string id, CacheEnvelope envelope)
        {
            if (envelope.Delete)
            {
                _l1.ApplyRemote(id, null, envelope);
                return;
            }

            try
            {
                var entity = (T)_meta.Deserialize(envelope.Payload);
                if (_meta.HasVersion)
                {
                    _meta.SetVersion(entity, envelope.Version);
                }

                _l1.ApplyRemote(id, entity, envelope);
            }
            catch (Exception ex)
            {
                _client.Log.Warn("Deserialize failed: " + _meta.EntityName + "/" + id, ex);
            }
        }

        /// <summary>
        /// 回拉队列入队。同一 key 只保留最高版本；-1 是强制回拉哨兵（用于版本被拒后修正 L1）。
        /// 队列满时丢弃并告警，由 L1 TTL 兜底。
        /// </summary>
        private void EnqueueRefresh(string id, long version)
        {
            _refreshVersions.AddOrUpdate(
                id,
                version,
                (_, existing) => version < 0 ? -1 : Math.Max(existing, version));

            if (_refreshQueue.Writer.TryWrite(id))
            {
                _client.Metrics.IncRefreshEnqueued();
                return;
            }

            _client.Metrics.IncRefreshDropped();
            _refreshVersions.TryRemove(id, out _);
            _client.Log.Warn("Refresh queue full; dropped refresh for " + _meta.EntityName + "/" + id);
        }

        /// <summary>回拉循环：订阅回调只入队，真正的 L2 HGETALL 在这里批量做，避免阻塞 pub/sub 线程。</summary>
        private async Task RefreshLoopAsync(CancellationToken cancellationToken)
        {
            var reader = _refreshQueue.Reader;
            try
            {
                while (await reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    var ids = new HashSet<string>(StringComparer.Ordinal);
                    while (ids.Count < 256 && reader.TryRead(out var id))
                    {
                        ids.Add(id);
                    }

                    var work = new List<(string Id, long Version)>(ids.Count);
                    foreach (var id in ids)
                    {
                        if (_refreshVersions.TryRemove(id, out var version))
                        {
                            work.Add((id, version));
                        }
                    }

                    if (work.Count > 0)
                    {
                        await RefreshBatchWithRetryAsync(work, cancellationToken).ConfigureAwait(false);
                    }
                }
            }
            catch (OperationCanceledException)
            {
                // shutting down
            }
            catch (Exception ex)
            {
                _client.Log.Error("Refresh loop failed: " + _meta.EntityName, ex);
            }
        }

        /// <summary>回拉失败按 RefreshRetryMax 重试；最终失败只告警，不阻塞后续消息。</summary>
        private async Task RefreshBatchWithRetryAsync(
            List<(string Id, long Version)> work,
            CancellationToken cancellationToken)
        {
            var maxRetry = _client.Options.PubSub.RefreshRetryMax;
            for (var attempt = 0; ; attempt++)
            {
                try
                {
                    await RefreshBatchOnceAsync(work, cancellationToken).ConfigureAwait(false);
                    return;
                }
                catch (OperationCanceledException)
                {
                    return;
                }
                catch (Exception ex)
                {
                    if (attempt >= maxRetry)
                    {
                        _client.Metrics.AddRefreshDropped(work.Count);
                        _client.Log.Warn(
                            "Refresh from L2 failed after " + (attempt + 1) + " attempts: " + _meta.EntityName,
                            ex);
                        return;
                    }

                    try
                    {
                        await Task.Delay(
                                _client.Options.PubSub.RefreshRetryDelayMs * (attempt + 1),
                                cancellationToken)
                            .ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        return;
                    }
                }
            }
        }

        /// <summary>批量回拉：一次 IBatch HGETALL；L2 为空视为已删除，应用 tombstone。</summary>
        private async Task RefreshBatchOnceAsync(
            List<(string Id, long Version)> work,
            CancellationToken cancellationToken)
        {
            var db = _client.Redis.Database;
            var batch = db.CreateBatch();
            var tasks = new List<(string Id, long Version, Task<HashEntry[]> Task)>(work.Count);

            foreach (var item in work)
            {
                tasks.Add((item.Id, item.Version, batch.HashGetAllAsync(DataKey(item.Id))));
            }

            batch.Execute();

            foreach (var item in tasks)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var entries = await item.Task.ConfigureAwait(false);
                var envelope = RedisEnvelopeCodec.Parse(entries);

                if (item.Version < 0)
                {
                    if (envelope == null)
                    {
                        _l1.Remove(item.Id);
                    }
                    else
                    {
                        ApplyEnvelope(item.Id, envelope);
                    }

                    continue;
                }

                if (envelope == null || envelope.Delete)
                {
                    _l1.ApplyRemote(item.Id, null, CacheEnvelope.Tombstone(item.Version));
                    continue;
                }

                ApplyEnvelope(item.Id, envelope);
            }
        }

        /// <summary>pub/sub 回调：只做解码与轻量版本判断，然后入队/删 L1，绝不阻塞订阅线程。</summary>
        private void OnPubSubMessage(RedisChannel channel, RedisValue value)
        {
            try
            {
                _client.Metrics.IncPubSubMessage();
                var bytes = (byte[]?)value;
                if (!CacheMessageCodec.TryDecode(bytes, out var message))
                {
                    _client.Log.Warn("Invalid pub/sub message for " + _meta.EntityName);
                    return;
                }

                ((ICacheTable)this).OnRemoteMessage(message.Op, message.Key, message.Version);
            }
            catch (Exception ex)
            {
                _client.Log.Warn("Pub/sub handler failed for " + _meta.EntityName, ex);
            }
        }

        private async Task RegisterEntityAsync()
        {
            try
            {
                await _client.Redis
                    .SetAddAsync(_client.KeySpace.EntitiesKey, _meta.EntityName)
                    .ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _client.Log.Debug("Register entity failed: " + _meta.EntityName + " " + ex.Message);
            }
        }

        private static void ValidateKey(string id)
        {
            if (string.IsNullOrEmpty(id))
            {
                throw new ArgumentException("Cache key cannot be null or empty.", nameof(id));
            }
        }

        /// <summary>
        /// 单 key 落库失败：按 attempts 指数退避，把 dirty score 改成“下次处理时间”；
        /// 超过 MaxRetry 后移入死信 ZSET 并告警（或保持最大退避重试）。
        /// 新写会更新 dirty score，下一轮检测到 score 变化会重置 attempts。
        /// </summary>
        private async Task HandleFailureAsync(string id, double score, long version, long now)
        {
            var options = _client.Options.Flush;
            var state = _retryStates.GetOrAdd(id, _ => new RetryState { LastScore = score });

            if (state.LastScore != score)
            {
                state.Attempts = 0;
                state.LastScore = score;
            }

            state.Attempts++;

            if (state.Attempts > options.MaxRetry)
            {
                if (options.DeadLetterEnabled)
                {
                    var deadMember = id + "@" + version.ToString(CultureInfo.InvariantCulture);
                    try
                    {
                        await _client.Redis
                            .ZRemIfScoreUnchangedAsync(_dirtyKey, id, score)
                            .ConfigureAwait(false);
                        await _client.Redis
                            .AddDeadLetterAsync(_deadKey, deadMember, now)
                            .ConfigureAwait(false);
                        _client.Metrics.IncDeadLetter();
                        _client.Log.Alarm("Dead letter: " + _meta.EntityName + "/" + deadMember);
                    }
                    catch (Exception ex)
                    {
                        _client.Redis.ReportFailure(ex);
                    }
                }
                else
                {
                    var maxScore = now + options.BackoffMaxMs;
                    try
                    {
                        await _client.Redis
                            .RescheduleDirtyAsync(_dirtyKey, id, maxScore)
                            .ConfigureAwait(false);
                        state.LastScore = maxScore;
                        state.Attempts = options.MaxRetry;
                    }
                    catch (Exception ex)
                    {
                        _client.Redis.ReportFailure(ex);
                    }
                }

                _retryStates.TryRemove(id, out _);
                return;
            }

            var exponent = Math.Min(state.Attempts - 1, 10);
            var delay = Math.Min(options.BackoffBaseMs * (1 << exponent), options.BackoffMaxMs);
            var nextScore = now + delay;

            try
            {
                await _client.Redis.RescheduleDirtyAsync(_dirtyKey, id, nextScore).ConfigureAwait(false);
                state.LastScore = nextScore;
            }
            catch (Exception ex)
            {
                _client.Redis.ReportFailure(ex);
            }
        }

        /// <summary>DB 成功后按 score 校验移除 dirty；Redis 失败不影响已提交的 DB 写，下轮会幂等重试。</summary>
        private async Task MarkPersistedAsync(FlushItem item)
        {
            try
            {
                var removed = await _client.Redis
                    .ZRemIfScoreUnchangedAsync(_dirtyKey, item.Id, item.Score)
                    .ConfigureAwait(false);

                if (!removed)
                {
                    _client.Log.Debug("Dirty score changed during persist; key kept for next round.");
                }
            }
            catch (Exception ex)
            {
                // DB 已成功，dirty 标记残留会在下轮重复落库；由于落库幂等，这里只记日志。
                _client.Redis.ReportFailure(ex);
            }

            _client.Metrics.AddFlushSuccess(1);
            _retryStates.TryRemove(item.Id, out _);
        }

        /// <summary>DB 失败分类：连接/超时/死锁才触发熔断，约束类错误只按单 key 重试/死信。</summary>
        private void HandleDbFailure(Exception exception)
        {
            if (DbErrorClassifier.IsTransient(exception))
            {
                _client.L3Breaker.ReportFailure();
            }

            _client.Metrics.AddFlushFailure(1);
            _client.Log.Warn("DB persist failed: " + _meta.EntityName, exception);
        }

        /// <summary>
        /// 按删除/更新分组落库：
        /// - 无 VERSION 实体走批量 Storageable/Deleteable，失败后降级为逐条，隔离坏行；
        /// - 有 VERSION 实体逐条带 VERSION 条件写，避免旧 Leader 覆盖新数据。
        /// 每个 key 成功后单独 ZREM；失败只影响自身。
        /// </summary>
        private async Task ExecuteDbWritesAsync(
            List<FlushItem> items,
            long now,
            CancellationToken cancellationToken)
        {
            if (items.Count == 0)
            {
                return;
            }

            var database = _client.Database;
            var deletes = items.Where(static i => i.IsDelete).ToList();
            var upserts = items.Where(static i => !i.IsDelete).ToList();

            if (deletes.Count > 0)
            {
                if (_meta.HasVersion)
                {
                    foreach (var item in deletes)
                    {
                        try
                        {
                            var keyValues = _meta.ParseKey(item.Id);
                            await database
                                .DeleteOneAsync<T>(
                                    keyValues,
                                    _meta.KeyProperties,
                                    _meta.VersionProperty,
                                    item.Envelope.Version,
                                    cancellationToken)
                                .ConfigureAwait(false);
                            _client.L3Breaker.ReportSuccess();
                            await MarkPersistedAsync(item).ConfigureAwait(false);
                        }
                        catch (Exception ex)
                        {
                            HandleDbFailure(ex);
                            await HandleFailureAsync(item.Id, item.Score, item.Envelope.Version, now)
                                .ConfigureAwait(false);
                        }
                    }
                }
                else
                {
                    var deleteItems = deletes
                        .Select(i => (_meta.ParseKey(i.Id), i.Envelope.Version))
                        .ToList();

                    try
                    {
                        await database
                            .DeleteBatchAsync<T>(deleteItems, _meta.KeyProperties, null, cancellationToken)
                            .ConfigureAwait(false);
                        _client.L3Breaker.ReportSuccess();
                        foreach (var item in deletes)
                        {
                            await MarkPersistedAsync(item).ConfigureAwait(false);
                        }
                    }
                    catch (Exception ex)
                    {
                        HandleDbFailure(ex);
                        foreach (var item in deletes)
                        {
                            try
                            {
                                var keyValues = _meta.ParseKey(item.Id);
                                await database
                                    .DeleteOneAsync<T>(
                                        keyValues,
                                        _meta.KeyProperties,
                                        null,
                                        item.Envelope.Version,
                                        cancellationToken)
                                    .ConfigureAwait(false);
                                await MarkPersistedAsync(item).ConfigureAwait(false);
                            }
                            catch (Exception inner)
                            {
                                HandleDbFailure(inner);
                                await HandleFailureAsync(item.Id, item.Score, item.Envelope.Version, now)
                                    .ConfigureAwait(false);
                            }
                        }
                    }
                }
            }

            if (upserts.Count > 0)
            {
                if (_meta.HasVersion)
                {
                    foreach (var item in upserts)
                    {
                        try
                        {
                            await database
                                .UpsertOneAsync<T>(
                                    item.Entity!,
                                    _meta.KeyProperties,
                                    _meta.VersionProperty,
                                    item.Envelope.Version,
                                    cancellationToken)
                                .ConfigureAwait(false);
                            _client.L3Breaker.ReportSuccess();
                            await MarkPersistedAsync(item).ConfigureAwait(false);
                        }
                        catch (Exception ex)
                        {
                            HandleDbFailure(ex);
                            await HandleFailureAsync(item.Id, item.Score, item.Envelope.Version, now)
                                .ConfigureAwait(false);
                        }
                    }
                }
                else
                {
                    var entities = upserts.Select(static i => i.Entity!).ToList();
                    try
                    {
                        await database
                            .UpsertBatchAsync<T>(entities, _meta.KeyProperties, null, cancellationToken)
                            .ConfigureAwait(false);
                        _client.L3Breaker.ReportSuccess();
                        foreach (var item in upserts)
                        {
                            await MarkPersistedAsync(item).ConfigureAwait(false);
                        }
                    }
                    catch (Exception ex)
                    {
                        HandleDbFailure(ex);
                        foreach (var item in upserts)
                        {
                            try
                            {
                                await database
                                    .UpsertOneAsync<T>(
                                        item.Entity!,
                                        _meta.KeyProperties,
                                        null,
                                        item.Envelope.Version,
                                        cancellationToken)
                                    .ConfigureAwait(false);
                                await MarkPersistedAsync(item).ConfigureAwait(false);
                            }
                            catch (Exception inner)
                            {
                                HandleDbFailure(inner);
                                await HandleFailureAsync(item.Id, item.Score, item.Envelope.Version, now)
                                    .ConfigureAwait(false);
                            }
                        }
                    }
                }
            }
        }

        /// <summary>
        /// Leader 单轮落库：ZRANGEBYSCORE 取到期脏 key → 批量 HGETALL 最新值 → 分组写 DB → 按 score ZREM。
        /// 数据源永远是 L2，不使用入队时的内存快照，保证落库的是最后一次写。
        /// </summary>
        public async Task FlushDirtyAsync(CancellationToken cancellationToken)
        {
            if (!_client.Database.Enabled || !_client.Redis.Enabled)
            {
                return;
            }

            var options = _client.Options.Flush;
            var stopwatch = Stopwatch.StartNew();
            var batches = 0;

            while (batches < options.MaxBatchesPerRound
                   && stopwatch.ElapsedMilliseconds < options.RoundBudgetMs)
            {
                cancellationToken.ThrowIfCancellationRequested();

                if (!_client.L3Breaker.AllowRequest())
                {
                    return;
                }

                var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                var entries = await _client.Redis
                    .GetDirtyBatchAsync(_dirtyKey, now, options.BatchSize)
                    .ConfigureAwait(false);

                if (entries.Length == 0)
                {
                    return;
                }

                batches++;

                var redis = _client.Redis;
                var db = redis.Database;
                var batch = db.CreateBatch();
                var fetches = new List<(string Id, double Score, Task<HashEntry[]> Task)>(entries.Length);

                foreach (var entry in entries)
                {
                    var id = entry.Element.ToString();
                    if (string.IsNullOrEmpty(id))
                    {
                        continue;
                    }

                    fetches.Add((id, entry.Score, batch.HashGetAllAsync(DataKey(id))));
                }

                try
                {
                    batch.Execute();
                }
                catch (Exception ex)
                {
                    redis.ReportFailure(ex);
                    foreach (var fetch in fetches)
                    {
                        await HandleFailureAsync(fetch.Id, fetch.Score, 0, now).ConfigureAwait(false);
                    }

                    return;
                }

                var items = new List<FlushItem>(fetches.Count);
                foreach (var fetch in fetches)
                {
                    CacheEnvelope? envelope;
                    try
                    {
                        var hash = await fetch.Task.ConfigureAwait(false);
                        envelope = RedisEnvelopeCodec.Parse(hash);
                    }
                    catch (Exception ex)
                    {
                        redis.ReportFailure(ex);
                        await HandleFailureAsync(fetch.Id, fetch.Score, 0, now).ConfigureAwait(false);
                        continue;
                    }

                    if (envelope == null)
                    {
                        await redis
                            .ZRemIfScoreUnchangedAsync(_dirtyKey, fetch.Id, fetch.Score)
                            .ConfigureAwait(false);
                        _client.Log.Alarm("Dirty key missing in L2: " + _meta.EntityName + "/" + fetch.Id);
                        _retryStates.TryRemove(fetch.Id, out _);
                        continue;
                    }

                    if (envelope.Delete)
                    {
                        items.Add(new FlushItem(fetch.Id, fetch.Score, envelope, null));
                        continue;
                    }

                    try
                    {
                        var entity = (T)_meta.Deserialize(envelope.Payload);
                        if (_meta.HasVersion)
                        {
                            _meta.SetVersion(entity, envelope.Version);
                        }

                        items.Add(new FlushItem(fetch.Id, fetch.Score, envelope, entity));
                    }
                    catch (Exception ex)
                    {
                        _client.Log.Warn(
                            "Flush deserialize failed: " + _meta.EntityName + "/" + fetch.Id,
                            ex);
                        await HandleFailureAsync(fetch.Id, fetch.Score, envelope.Version, now)
                            .ConfigureAwait(false);
                    }
                }

                await ExecuteDbWritesAsync(items, now, cancellationToken).ConfigureAwait(false);
            }
        }

        /// <summary>强制从 L2 回拉单个 key；L2 为空时删除 L1，强制下次读回源。</summary>
        public Task RefreshAsync(string id, CancellationToken cancellationToken)
        {
            return RefreshBatchOnceAsync(new List<(string Id, long Version)> { (id, -1) }, cancellationToken);
        }

        /// <summary>写泵成功：清除 L1 pending（仅当 L1 仍是写入时的版本）。</summary>
        void ICacheTable.OnL2WriteCompleted(string id, long version)
        {
            _l1.ClearPending(id, version);
        }

        /// <summary>L2 拒绝旧版本：清 pending + 强制回拉 L2，修正本地旧值。</summary>
        void ICacheTable.OnL2WriteRejected(string id, long version)
        {
            _l1.ClearPending(id, version);
            EnqueueRefresh(id, -1);
            _client.Log.Warn("L2 rejected stale version: " + _meta.EntityName + "/" + id + "@" + version);
        }

        /// <summary>
        /// 远端消息处理：
        /// U=仅当本地已缓存且版本较旧时回拉 L2；
        /// D=直接落 tombstone，防止在途读把已删除数据写回 L1；
        /// I=直接删 L1。
        /// </summary>
        void ICacheTable.OnRemoteMessage(byte op, string id, long version)
        {
            if (string.IsNullOrEmpty(id))
            {
                return;
            }

            switch (op)
            {
                case CacheOps.Upsert:
                    if (!_l1.TryGetVersion(id, out var localVersion) || localVersion >= version)
                    {
                        return;
                    }

                    EnqueueRefresh(id, version);
                    break;

                case CacheOps.Delete:
                    _l1.ApplyRemote(id, null, CacheEnvelope.Tombstone(version));
                    break;

                case CacheOps.Invalidate:
                    _l1.Remove(id);
                    break;
            }
        }

        /// <summary>L1 淘汰扫描；Pending 条目不会被淘汰。</summary>
        void ICacheTable.EvictL1()
        {
            _l1.EvictIfNeeded();
        }

        string ICacheTable.EntityName => _meta.EntityName;

        Type ICacheTable.EntityType => typeof(T);

        string ICacheTable.Tag => _tag;

        RedisKey ICacheTable.DataKey(string id) => DataKey(id);

        RedisKey ICacheTable.DirtyKey => _dirtyKey;

        RedisKey ICacheTable.DeadKey => _deadKey;

        string ICacheTable.Channel => _channel;

        /// <summary>实体数据 key：{cache:CacheName:Entity}:data:{id}。</summary>
        private RedisKey DataKey(string id)
        {
            return _dataPrefix + id;
        }

        /// <summary>取消订阅、停止回拉循环；由 MRedisCacheClient.DisposeAsync 统一调用。</summary>
        void IDisposable.Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            if (_pubSubHandler != null)
            {
                _client.Redis.Unsubscribe(_channel, _pubSubHandler);
            }

            try
            {
                _refreshCts.Cancel();
            }
            catch
            {
                // ignore
            }

            _refreshQueue.Writer.TryComplete();
        }

        /// <summary>
        /// 落库重试状态（仅 Leader 的落库线程访问）。
        /// LastScore 用于识别“处理期间是否又发生了新写”：score 变了就重置 attempts。
        /// </summary>
        private sealed class RetryState
        {
            /// <summary>连续失败次数；score 变化（新写）时重置为 0。</summary>
            public int Attempts;

            /// <summary>上次处理时的 dirty score；用于识别处理期间是否又发生了新写。</summary>
            public double LastScore;
        }

        /// <summary>落库批次中的一项：L2 最新信封 + 对应 dirty score。</summary>
        private readonly struct FlushItem
        {
            public FlushItem(string id, double score, CacheEnvelope envelope, T? entity)
            {
                Id = id;
                Score = score;
                Envelope = envelope;
                Entity = entity;
            }

            /// <summary>实体主键/联合 key（dirty ZSET member）。</summary>
            public string Id { get; }

            /// <summary>处理时读取到的 dirty score；ZREM 时用于校验是否被新写改动。</summary>
            public double Score { get; }

            /// <summary>从 L2 HGETALL 读到的最新信封（版本 + 删除标记 + payload）。</summary>
            public CacheEnvelope Envelope { get; }

            /// <summary>反序列化后的实体；tombstone 为 null。</summary>
            public T? Entity { get; }

            /// <summary>是否为删除 tombstone。</summary>
            public bool IsDelete => Envelope.Delete;
        }
    }
}

using System;
using System.Threading.Tasks;
using MRedisCache.Internal;
using StackExchange.Redis;

namespace MRedisCache.Redis
{
    /// <summary>
    /// Redis 访问封装：连接/订阅器、Lua 执行、脏队列/死信、Leader 锁、sharded pub/sub。
    /// 连接失败不阻止进程启动；连接事件与操作结果会更新 L2 健康状态。
    /// </summary>
    internal sealed class RedisHub : IDisposable
    {
        /// <summary>日志门面：记录连接失败/恢复、订阅失败、释放异常。</summary>
        private readonly CacheLog _log;

        /// <summary>L2 健康状态：连接事件与操作失败/成功都上报到这里。</summary>
        private readonly L2Health _health;

        /// <summary>StackExchange.Redis 多路复用连接；Redis 未配置/初始化失败时为 null。</summary>
        private readonly ConnectionMultiplexer? _mux;

        /// <summary>默认数据库句柄。</summary>
        private readonly IDatabase? _db;

        /// <summary>订阅器，用于实体级 sharded pub/sub。</summary>
        private readonly ISubscriber? _subscriber;

        /// <summary>
        /// 建立 Redis 连接与订阅器。AbortOnConnectFail=false：Redis 暂时不可用时进程仍可启动，
        /// 后续由连接事件/写泵重试自行恢复；连接串非法或初始化异常则 L2 对本进程禁用并告警。
        /// </summary>
        public RedisHub(MRedisCacheOptions options, CacheLog log, L2Health health)
        {
            _log = log;
            _health = health;

            if (string.IsNullOrWhiteSpace(options.RedisConnectionString))
            {
                Enabled = false;
                return;
            }

            try
            {
                var config = ConfigurationOptions.Parse(options.RedisConnectionString);
                config.AbortOnConnectFail = false;
                config.ConnectTimeout = options.RedisConnectTimeoutMs;
                config.SyncTimeout = options.RedisSyncTimeoutMs;
                config.AsyncTimeout = options.RedisCommandTimeoutMs;
                config.DefaultDatabase = options.RedisDatabase;

                if (options.RedisDatabase != 0)
                {
                    log.Warn("Redis Cluster only supports database 0; configured database " + options.RedisDatabase + " may fail.");
                }

                _mux = ConnectionMultiplexer.Connect(config);
                _db = _mux.GetDatabase(options.RedisDatabase);
                _subscriber = _mux.GetSubscriber();

                _mux.ConnectionFailed += (_, args) =>
                {
                    _health.ReportFailure();
                    log.Warn("Redis connection failed: " + args.FailureType + " " + args.Exception?.Message);
                };

                _mux.ConnectionRestored += (_, args) =>
                {
                    _health.ReportSuccess();
                    log.Info("Redis connection restored: " + args.EndPoint);
                };

                Enabled = true;
            }
            catch (Exception ex)
            {
                log.Error("Redis initialization failed; L2 disabled for this process.", ex);
                _mux = null;
                _db = null;
                _subscriber = null;
                Enabled = false;
            }
        }

        /// <summary>L2 是否可用（连接串已配置且初始化成功）。</summary>
        public bool Enabled { get; }

        /// <summary>当前是否与 Redis 保持连接（诊断用）。</summary>
        public bool IsConnected => _mux != null && _mux.IsConnected;

        /// <summary>默认数据库句柄；L2 未启用时访问会抛异常。</summary>
        public IDatabase Database
        {
            get
            {
                if (_db == null)
                {
                    throw new InvalidOperationException("Redis is not enabled.");
                }

                return _db;
            }
        }

        /// <summary>读取数据 HASH 的 version/payload/delete；key 不存在返回 null。</summary>
        public async Task<CacheEnvelope?> GetEnvelopeAsync(RedisKey dataKey)
        {
            var entries = await Database.HashGetAllAsync(dataKey).ConfigureAwait(false);
            return RedisEnvelopeCodec.Parse(entries);
        }

        /// <summary>同步版读取信封（供同步 Get 使用）。</summary>
        public CacheEnvelope? GetEnvelope(RedisKey dataKey)
        {
            var entries = Database.HashGetAll(dataKey);
            return RedisEnvelopeCodec.Parse(entries);
        }

        /// <summary>取 score ≤ maxScore 的脏 key（即已到处理时间），按 score 升序，最多 count 条。</summary>
        public async Task<SortedSetEntry[]> GetDirtyBatchAsync(RedisKey dirtyKey, double maxScore, int count)
        {
            if (count <= 0)
            {
                return Array.Empty<SortedSetEntry>();
            }

            return await Database
                .SortedSetRangeByScoreWithScoresAsync(
                    dirtyKey,
                    double.NegativeInfinity,
                    maxScore,
                    Exclude.None,
                    Order.Ascending,
                    0,
                    count)
                .ConfigureAwait(false);
        }

        /// <summary>
        /// 落库成功后移除 dirty：仅当 score 与处理时一致才 ZREM。
        /// 返回 true 表示已移除/本就不存在；false 表示处理期间有新写，保留给下一轮。
        /// </summary>
        public async Task<bool> ZRemIfScoreUnchangedAsync(RedisKey dirtyKey, string member, double expectedScore)
        {
            var result = await Database.ScriptEvaluateAsync(
                LuaScripts.ZRemIfScoreUnchanged,
                new
                {
                    dirtyKey = (RedisKey)dirtyKey,
                    member = (RedisValue)member,
                    expectedScore = (RedisValue)expectedScore
                }).ConfigureAwait(false);

            return !result.IsNull && (long)result == 1;
        }

        /// <summary>把 dirty score 改成“下次处理时间”，用于失败退避/无死信模式。</summary>
        public Task RescheduleDirtyAsync(RedisKey dirtyKey, string member, double score)
        {
            return Database.SortedSetAddAsync(dirtyKey, member, score);
        }

        /// <summary>写入死信 ZSET（member=主键@版本），供人工排查/重放。</summary>
        public Task AddDeadLetterAsync(RedisKey deadKey, string member, double score)
        {
            return Database.SortedSetAddAsync(deadKey, member, score);
        }

        /// <summary>尝试获取 Leader 锁：SET NX PX，成功返回 true。</summary>
        public async Task<bool> TryAcquireLeaderAsync(RedisKey lockKey, string instanceId, int ttlMs)
        {
            return await Database.StringSetAsync(
                lockKey,
                instanceId,
                TimeSpan.FromMilliseconds(ttlMs),
                When.NotExists).ConfigureAwait(false);
        }

        /// <summary>续约 Leader 锁；锁已被别人持有返回 false，调用方必须立即停止落库。</summary>
        public async Task<bool> RenewLeaderAsync(RedisKey lockKey, string instanceId, int ttlMs)
        {
            var result = await Database.ScriptEvaluateAsync(
                LuaScripts.LeaderRenew,
                new
                {
                    lockKey = (RedisKey)lockKey,
                    instanceId = (RedisValue)instanceId,
                    ttlMs = (RedisValue)ttlMs
                }).ConfigureAwait(false);

            return !result.IsNull && (long)result == 1;
        }

        /// <summary>释放自己持有的 Leader 锁。</summary>
        public async Task ReleaseLeaderAsync(RedisKey lockKey, string instanceId)
        {
            await Database.ScriptEvaluateAsync(
                LuaScripts.LeaderRelease,
                new
                {
                    lockKey = (RedisKey)lockKey,
                    instanceId = (RedisValue)instanceId
                }).ConfigureAwait(false);
        }

        /// <summary>Redis INCR，用于 workerId 兜底分配。</summary>
        public Task<long> IncrementAsync(RedisKey key)
        {
            return Database.StringIncrementAsync(key);
        }

        /// <summary>注册实体名到全局 SET（运维诊断用）。</summary>
        public Task SetAddAsync(RedisKey key, RedisValue value)
        {
            return Database.SetAddAsync(key, value);
        }

        /// <summary>
        /// 订阅实体级 sharded channel。订阅失败只记日志并标记 L2 失败，
        /// 不影响进程启动；跨实例同步退化到 L1 TTL 兜底。
        /// </summary>
        public void Subscribe(string channel, Action<RedisChannel, RedisValue> handler)
        {
            if (_subscriber == null)
            {
                return;
            }

            try
            {
                _subscriber.Subscribe(RedisChannel.Sharded(channel), handler);
            }
            catch (Exception ex)
            {
                _health.ReportFailure();
                _log.Warn("Redis sharded subscribe failed: " + channel, ex);
            }
        }

        /// <summary>取消实体级 channel 订阅（表 Dispose 时调用）。</summary>
        public void Unsubscribe(string channel, Action<RedisChannel, RedisValue> handler)
        {
            if (_subscriber == null)
            {
                return;
            }

            try
            {
                _subscriber.Unsubscribe(RedisChannel.Sharded(channel), handler);
            }
            catch (Exception ex)
            {
                _log.Warn("Redis unsubscribe failed: " + channel, ex);
            }
        }

        /// <summary>上报一次 Redis 成功，恢复 L2 健康状态。</summary>
        public void ReportSuccess()
        {
            _health.ReportSuccess();
        }

        /// <summary>上报一次 Redis 失败，累计到阈值后进入降级。</summary>
        public void ReportFailure(Exception exception)
        {
            _health.ReportFailure();
            _log.Warn("Redis operation failed: " + exception.Message, exception);
        }

        /// <summary>取消全部订阅并释放多路复用连接。</summary>
        public void Dispose()
        {
            try
            {
                _subscriber?.UnsubscribeAll();
            }
            catch
            {
                // ignore
            }

            try
            {
                _mux?.Dispose();
            }
            catch (Exception ex)
            {
                _log.Warn("Redis dispose failed.", ex);
            }
        }
    }
}

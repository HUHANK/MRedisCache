using System;
using SqlSugar;

namespace MRedisCache
{
    /// <summary>日志级别。</summary>
    public enum CacheLogLevel
    {
        /// <summary>调试信息。</summary>
        Debug = 0,

        /// <summary>普通运行信息。</summary>
        Info = 1,

        /// <summary>可恢复异常、降级、重试等信息。</summary>
        Warn = 2,

        /// <summary>错误或告警。</summary>
        Error = 3
    }

    /// <summary>Set 写 API 的 L2 刷新模式。</summary>
    public enum L2WriteMode
    {
        /// <summary>只写 L1 即返回，后台尽快刷 L2（默认，写延迟最低）。</summary>
        MemoryOnly = 0,

        /// <summary>等待 L2 写入结果再返回（最多 WriteTimeoutMs），跨实例可见性更稳。</summary>
        WaitForL2 = 1
    }

    /// <summary>
    /// 三级缓存配置。所有集合/对象都在构造时初始化，可直接用对象初始化器或配置绑定。
    /// </summary>
    public sealed class MRedisCacheOptions
    {
        /// <summary>缓存命名空间，参与所有 Redis key，避免同一 Redis 上多套缓存互相覆盖。</summary>
        public string CacheName { get; set; } = "default";

        /// <summary>Redis key 前缀，默认 cache。与 CacheName、实体名共同组成 hash tag。</summary>
        public string KeyPrefix { get; set; } = "cache";

        /// <summary>
        /// Redis Cluster 连接串；为空表示不启用 L2（仅 L1，且无法落库）。
        /// 配置后必须保证 Redis 版本 ≥ 7（本库使用 sharded pub/sub）。
        /// </summary>
        public string? RedisConnectionString { get; set; }

        /// <summary>Redis 逻辑库；Redis Cluster 只支持 0。</summary>
        public int RedisDatabase { get; set; } = 0;

        /// <summary>建立连接的超时时间（毫秒）。</summary>
        public int RedisConnectTimeoutMs { get; set; } = 2000;

        /// <summary>同步命令超时时间（毫秒）。</summary>
        public int RedisSyncTimeoutMs { get; set; } = 1000;

        /// <summary>异步命令超时时间（毫秒）。</summary>
        public int RedisCommandTimeoutMs { get; set; } = 1000;

        /// <summary>单次 Get 的总等待上限（含 L2/L3 回源）。</summary>
        public int ReadTimeoutMs { get; set; } = 5000;

        /// <summary>L1 本地缓存配置。</summary>
        public L1Options L1 { get; set; } = new L1Options();

        /// <summary>L1 → L2 异步写泵配置。</summary>
        public L2WriteOptions L2Write { get; set; } = new L2WriteOptions();

        /// <summary>跨实例 pub/sub 与回拉配置。</summary>
        public PubSubOptions PubSub { get; set; } = new PubSubOptions();

        /// <summary>L2 → L3 落库配置。</summary>
        public FlushOptions Flush { get; set; } = new FlushOptions();

        /// <summary>单实例落库 Leader 选举配置。</summary>
        public LeaderOptions Leader { get; set; } = new LeaderOptions();

        /// <summary>L2/L3 健康与熔断配置。</summary>
        public HealthOptions Health { get; set; } = new HealthOptions();

        /// <summary>版本号生成配置。</summary>
        public VersionOptions Version { get; set; } = new VersionOptions();

        /// <summary>优雅关闭预算配置。</summary>
        public ShutdownOptions Shutdown { get; set; } = new ShutdownOptions();

        /// <summary>L3 数据库配置。启用时必须同时配置 Redis（L2 是落库的唯一数据源）。</summary>
        public DatabaseOptions Database { get; set; } = new DatabaseOptions();

        /// <summary>日志回调，禁止打印 payload。</summary>
        public Action<CacheLogLevel, string, Exception?>? Log { get; set; }

        /// <summary>告警回调（降级、死信、队列满等）。</summary>
        public Action<string>? Alarm { get; set; }

        /// <summary>校验配置；非法配置在客户端创建阶段 fail-fast。</summary>
        internal void Validate()
        {
            if (string.IsNullOrWhiteSpace(CacheName))
            {
                throw new ArgumentException("CacheName cannot be empty.", nameof(CacheName));
            }

            if (string.IsNullOrWhiteSpace(KeyPrefix))
            {
                throw new ArgumentException("KeyPrefix cannot be empty.", nameof(KeyPrefix));
            }

            if (KeyPrefix.IndexOf('{') >= 0 || KeyPrefix.IndexOf('}') >= 0)
            {
                throw new ArgumentException("KeyPrefix cannot contain '{' or '}'.", nameof(KeyPrefix));
            }

            if (CacheName.IndexOf('{') >= 0 || CacheName.IndexOf('}') >= 0)
            {
                throw new ArgumentException("CacheName cannot contain '{' or '}'.", nameof(CacheName));
            }

            if (ReadTimeoutMs <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(ReadTimeoutMs), "ReadTimeoutMs must be > 0.");
            }

            if (L1.MaxEntries <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(L1.MaxEntries), "L1.MaxEntries must be > 0.");
            }

            if (L1.TtlSeconds <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(L1.TtlSeconds), "L1.TtlSeconds must be > 0.");
            }

            if (L1.EvictToPercent <= 0 || L1.EvictToPercent >= 100)
            {
                throw new ArgumentOutOfRangeException(nameof(L1.EvictToPercent), "L1.EvictToPercent must be between 1 and 99.");
            }

            if (L2Write.BatchSize <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(L2Write.BatchSize), "L2Write.BatchSize must be > 0.");
            }

            if (L2Write.MaxPendingKeys <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(L2Write.MaxPendingKeys), "L2Write.MaxPendingKeys must be > 0.");
            }

            if (L2Write.BatchWindowMicros < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(L2Write.BatchWindowMicros), "L2Write.BatchWindowMicros cannot be negative.");
            }

            if (L2Write.WriteTimeoutMs <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(L2Write.WriteTimeoutMs), "L2Write.WriteTimeoutMs must be > 0.");
            }

            if (PubSub.RefreshQueueCapacity <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(PubSub.RefreshQueueCapacity), "PubSub.RefreshQueueCapacity must be > 0.");
            }

            if (PubSub.RefreshRetryMax < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(PubSub.RefreshRetryMax), "PubSub.RefreshRetryMax cannot be negative.");
            }

            if (Flush.BatchSize <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(Flush.BatchSize), "Flush.BatchSize must be > 0.");
            }

            if (Flush.BatchIntervalMs <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(Flush.BatchIntervalMs), "Flush.BatchIntervalMs must be > 0.");
            }

            if (Flush.MaxRetry < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(Flush.MaxRetry), "Flush.MaxRetry cannot be negative.");
            }

            if (Flush.BackoffBaseMs <= 0 || Flush.BackoffMaxMs < Flush.BackoffBaseMs)
            {
                throw new ArgumentOutOfRangeException(nameof(Flush.BackoffBaseMs), "Flush backoff settings are invalid.");
            }

            if (Flush.RoundBudgetMs <= 0 || Flush.MaxBatchesPerRound <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(Flush.RoundBudgetMs), "Flush round budget settings are invalid.");
            }

            if (Leader.LockTtlMs <= 0 || Leader.RenewIntervalMs <= 0 || Leader.RenewIntervalMs >= Leader.LockTtlMs)
            {
                throw new ArgumentOutOfRangeException(nameof(Leader.LockTtlMs), "Leader.LockTtlMs must be > Leader.RenewIntervalMs > 0.");
            }

            if (Health.L2DegradeFailThreshold <= 0 || Health.L2DegradeDurationMs <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(Health.L2DegradeFailThreshold), "L2 health settings are invalid.");
            }

            if (Health.L3BreakerThreshold <= 0 || Health.L3BreakerOpenMs <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(Health.L3BreakerThreshold), "L3 breaker settings are invalid.");
            }

            if (Version.WorkerId.HasValue && (Version.WorkerId.Value < 0 || Version.WorkerId.Value > 1023))
            {
                throw new ArgumentOutOfRangeException(nameof(Version.WorkerId), "Version.WorkerId must be between 0 and 1023.");
            }

            if (Version.ClockBackwardToleranceMs < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(Version.ClockBackwardToleranceMs), "Version.ClockBackwardToleranceMs cannot be negative.");
            }

            if (Shutdown.DrainBudgetMs <= 0 || Shutdown.ChannelDrainMs <= 0 || Shutdown.FlushGraceMs < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(Shutdown.DrainBudgetMs), "Shutdown budget settings are invalid.");
            }

            if (Database.Enabled)
            {
                if (string.IsNullOrWhiteSpace(Database.ConnectionString))
                {
                    throw new ArgumentException("Database.ConnectionString is required when Database.Enabled is true.", nameof(Database.ConnectionString));
                }

                if (string.IsNullOrWhiteSpace(RedisConnectionString))
                {
                    throw new ArgumentException("RedisConnectionString is required when Database.Enabled is true: L2 is the single source for persistence.", nameof(RedisConnectionString));
                }
            }
        }
    }

    /// <summary>L1 本地缓存配置。</summary>
    public sealed class L1Options
    {
        /// <summary>最大条目数，超限时按访问时间淘汰；Pending 条目不会被淘汰。</summary>
        public int MaxEntries { get; set; } = 200000;

        /// <summary>绝对过期时间（秒）。PendingL2Sync 条目不会被 TTL 淘汰。</summary>
        public int TtlSeconds { get; set; } = 30;

        /// <summary>后台淘汰扫描间隔（毫秒）。</summary>
        public int EvictScanIntervalMs { get; set; } = 5000;

        /// <summary>容量超限时淘汰到该百分比。</summary>
        public int EvictToPercent { get; set; } = 80;
    }

    /// <summary>L1 → L2 异步写泵配置。</summary>
    public sealed class L2WriteOptions
    {
        /// <summary>写返回模式：默认只写 L1，也可等待 L2 结果。</summary>
        public L2WriteMode Mode { get; set; } = L2WriteMode.MemoryOnly;

        /// <summary>待刷 L2 的最大 key 数；超过后拒绝新 key 的写，避免 OOM。</summary>
        public int MaxPendingKeys { get; set; } = 200000;

        /// <summary>单批最多处理的 key 数。</summary>
        public int BatchSize { get; set; } = 256;

        /// <summary>收到第一条写之后等待的微秒数，用于合并同批突发写。</summary>
        public int BatchWindowMicros { get; set; } = 500;

        /// <summary>WaitForL2 模式下等待 L2 写入结果的上限（毫秒）。</summary>
        public int WriteTimeoutMs { get; set; } = 100;

        /// <summary>L2 写失败后的退避基数（毫秒）。</summary>
        public int FailureBackoffBaseMs { get; set; } = 100;

        /// <summary>L2 写失败后的最大退避时间（毫秒）。</summary>
        public int FailureBackoffMaxMs { get; set; } = 5000;
    }

    /// <summary>跨实例 pub/sub 与回拉配置。</summary>
    public sealed class PubSubOptions
    {
        /// <summary>回拉 L2 的队列容量；满时丢弃并告警，由 L1 TTL 兜底。</summary>
        public int RefreshQueueCapacity { get; set; } = 65536;

        /// <summary>回拉 L2 失败后的最大重试次数。</summary>
        public int RefreshRetryMax { get; set; } = 3;

        /// <summary>回拉重试的基础延迟（毫秒），按次数线性递增。</summary>
        public int RefreshRetryDelayMs { get; set; } = 50;
    }

    /// <summary>L2 → L3 落库配置。</summary>
    public sealed class FlushOptions
    {
        /// <summary>单批落库 key 数。</summary>
        public int BatchSize { get; set; } = 256;

        /// <summary>落库轮询间隔（毫秒）；决定 DB 时效。</summary>
        public int BatchIntervalMs { get; set; } = 200;

        /// <summary>单 key 最大重试次数；超过后进入死信 ZSET。</summary>
        public int MaxRetry { get; set; } = 10;

        /// <summary>指数退避基数（毫秒）。</summary>
        public int BackoffBaseMs { get; set; } = 100;

        /// <summary>指数退避上限（毫秒）。</summary>
        public int BackoffMaxMs { get; set; } = 5000;

        /// <summary>是否启用死信 ZSET；关闭时失败 key 会保持重试。</summary>
        public bool DeadLetterEnabled { get; set; } = true;

        /// <summary>单轮最多处理的批次数。</summary>
        public int MaxBatchesPerRound { get; set; } = 10;

        /// <summary>单轮落库时间预算（毫秒）。</summary>
        public int RoundBudgetMs { get; set; } = 1000;
    }

    /// <summary>单实例落库 Leader 选举配置。</summary>
    public sealed class LeaderOptions
    {
        /// <summary>Redis 锁 TTL（毫秒）；进程暂停超过该时间会失去 Leader 身份。</summary>
        public int LockTtlMs { get; set; } = 2000;

        /// <summary>续约间隔（毫秒），必须小于 LockTtlMs。</summary>
        public int RenewIntervalMs { get; set; } = 500;
    }

    /// <summary>L2/L3 健康与熔断配置。</summary>
    public sealed class HealthOptions
    {
        /// <summary>L2 连续失败多少次后进入降级。</summary>
        public int L2DegradeFailThreshold { get; set; } = 3;

        /// <summary>L2 降级持续时间（毫秒）；到期后重新尝试 L2。</summary>
        public int L2DegradeDurationMs { get; set; } = 1000;

        /// <summary>L3 连续失败多少次后打开熔断。</summary>
        public int L3BreakerThreshold { get; set; } = 5;

        /// <summary>L3 熔断打开时间（毫秒）；到期后放行半开探测。</summary>
        public int L3BreakerOpenMs { get; set; } = 30000;
    }

    /// <summary>版本号生成配置（雪花：41bit 毫秒 + 10bit workerId + 12bit 序号）。</summary>
    public sealed class VersionOptions
    {
        /// <summary>显式 workerId（0-1023）。为空时读本地文件，再退回 Redis INCR。</summary>
        public int? WorkerId { get; set; }

        /// <summary>workerId 持久化文件；为空时使用程序目录下 mrediscache.worker.id。</summary>
        public string? WorkerIdFile { get; set; }

        /// <summary>所有 workerId 来源都不可用时是否拒绝启动。</summary>
        public bool FailFastIfNoWorkerId { get; set; } = true;

        /// <summary>允许的时钟回拨毫秒数；超过后拒绝生成版本。</summary>
        public int ClockBackwardToleranceMs { get; set; } = 5;
    }

    /// <summary>优雅关闭预算配置。</summary>
    public sealed class ShutdownOptions
    {
        /// <summary>关闭总预算（毫秒）。</summary>
        public int DrainBudgetMs { get; set; } = 5000;

        /// <summary>L1 待刷 L2 数据的 drain 上限（毫秒）。</summary>
        public int ChannelDrainMs { get; set; } = 3000;

        /// <summary>等待当前落库批完成的宽限时间（毫秒）。</summary>
        public int FlushGraceMs { get; set; } = 1000;
    }

    /// <summary>L3 数据库配置（SqlSugar）。</summary>
    public sealed class DatabaseOptions
    {
        /// <summary>是否启用 L3。启用时必须同时配置 Redis 连接串。</summary>
        public bool Enabled { get; set; }

        /// <summary>SqlSugar 数据库类型。</summary>
        public DbType DbType { get; set; } = DbType.SqlServer;

        /// <summary>数据库连接串。</summary>
        public string ConnectionString { get; set; } = string.Empty;

        /// <summary>数据库命令超时时间（秒）。</summary>
        public int CommandTimeoutSeconds { get; set; } = 30;
    }
}

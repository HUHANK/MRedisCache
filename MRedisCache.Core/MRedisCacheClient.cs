using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using MRedisCache.Internal;
using MRedisCache.Persistence;
using MRedisCache.Redis;
using StackExchange.Redis;

namespace MRedisCache
{
    /// <summary>
    /// 三级缓存入口。每个进程持有一个实例；实例内通过 GetTable&lt;T&gt; 获取实体表。
    /// </summary>
    public sealed class MRedisCacheClient : IDisposable, IAsyncDisposable
    {
        /// <summary>
        /// 类型 → 表实例。用 Lazy 包一层：ConcurrentDictionary.GetOrAdd 的工厂可能被并发执行多次，
        /// 但只有 Lazy.Value 会被真正创建，避免重复订阅/重复注册。
        /// </summary>
        private readonly ConcurrentDictionary<Type, Lazy<ICacheTable>> _tables =
            new ConcurrentDictionary<Type, Lazy<ICacheTable>>();

        /// <summary>L1 后台淘汰循环的取消源。</summary>
        private readonly CancellationTokenSource _evictionCts = new CancellationTokenSource();

        /// <summary>落库 Leader 选举/续约；Redis + L3 同时启用时才创建。</summary>
        private readonly LeaderElector? _leader;

        /// <summary>落库调度器；只有 IsLeader=true 时才真正执行。</summary>
        private readonly FlushWorker? _flushWorker;

        /// <summary>L1 淘汰循环任务。</summary>
        private readonly Task? _evictionLoop;

        /// <summary>1=正在关闭；Set 返回 ShuttingDown，GetTable 抛 ObjectDisposedException。</summary>
        private int _shuttingDown;

        /// <summary>
        /// Dispose 幂等标记：0=未释放，1=已释放。
        /// 用 Interlocked.Exchange 保证重复/并发 Dispose 只执行一次完整关闭流程。
        /// </summary>
        private int _disposed;

        /// <summary>
        /// 装配顺序（与关闭顺序相反）：
        /// 指标/健康 → Redis → workerId/版本生成 → SqlSugar → L2 写泵 → Leader/落库 → L1 淘汰循环。
        /// 任何一步初始化失败都尽量降级而不是阻止进程启动（版本/配置非法除外）。
        /// </summary>
        private MRedisCacheClient(MRedisCacheOptions options)
        {
            Options = options;
            Log = new CacheLog(options);
            Metrics = new CacheMetrics();
            KeySpace = new KeySpace(options.KeyPrefix, options.CacheName);
            L2Health = new L2Health(
                options.Health.L2DegradeFailThreshold,
                options.Health.L2DegradeDurationMs,
                Metrics);
            L3Breaker = new L3CircuitBreaker(
                options.Health.L3BreakerThreshold,
                options.Health.L3BreakerOpenMs);

            Redis = new RedisHub(options, Log, L2Health);

            // 版本生成依赖 workerId：显式配置 → 本地文件 → Redis INCR → fail-fast/随机。
            VersionGenerator = new SnowflakeVersionGenerator(
                ResolveWorkerId(),
                options.Version.ClockBackwardToleranceMs);

            Database = new SqlSugarDatabase(options, Log);

            if (Redis.Enabled)
            {
                // L1 → L2 的唯一消费者；先启动，确保后续写入能立即被刷。
                WritePump = new L2WritePump(Redis, options, Log, Metrics, L2Health);
                WritePump.Start();
            }

            if (Redis.Enabled && Database.Enabled)
            {
                // 只有同时启用 L2+L3 才需要 Leader：单实例串行落库，保证 DB 顺序。 
                var instanceId = Guid.NewGuid().ToString("N");
                _leader = new LeaderElector(
                    Redis,
                    KeySpace.LeaderLockKey,
                    instanceId,
                    options.Leader.LockTtlMs,
                    options.Leader.RenewIntervalMs,
                    Log,
                    Metrics);
                _leader.Start();

                _flushWorker = new FlushWorker(
                    GetTablesSnapshot,
                    _leader,
                    L3Breaker,
                    options,
                    Log);
                _flushWorker.Start();
            }
            else if (Database.Enabled && !Redis.Enabled)
            {
                Log.Alarm("Database is enabled but Redis is unavailable; persistence is disabled.");
            }

            _evictionLoop = Task.Run(() => EvictionLoopAsync(_evictionCts.Token));
        }

        /// <summary>运行指标快照（实时读取，无需重置）。</summary>
        public CacheMetrics Metrics { get; }

        /// <summary>创建时校验过的配置快照；客户端生命周期内按只读使用。</summary>
        internal MRedisCacheOptions Options { get; }

        /// <summary>日志/告警门面，所有组件共用。</summary>
        internal CacheLog Log { get; }

        /// <summary>Redis key 命名空间（前缀 + CacheName），所有实体表共用。</summary>
        internal KeySpace KeySpace { get; }

        /// <summary>Redis 访问入口；RedisConnectionString 为空或初始化失败时 Enabled=false。</summary>
        internal RedisHub Redis { get; }

        /// <summary>L2 健康状态：连续失败降级、恢复；读写路径共享。</summary>
        internal L2Health L2Health { get; }

        /// <summary>L3 熔断器：读路径与落库路径共享，Open 时快速失败/暂停落库。</summary>
        internal L3CircuitBreaker L3Breaker { get; }

        /// <summary>SqlSugar 数据访问层；Database.Enabled=false 时 Enabled=false。</summary>
        internal SqlSugarDatabase Database { get; }

        /// <summary>
        /// L1→L2 写泵；仅 Redis 启用时创建并启动，否则为 null。
        /// 业务 Set 默认只入队到此，不等 L2 结果。
        /// </summary>
        internal L2WritePump? WritePump { get; }

        /// <summary>雪花版本生成器；同一进程内单调递增，workerId 启动时确定。</summary>
        internal SnowflakeVersionGenerator VersionGenerator { get; }

        /// <summary>是否正在关闭；Set/Remove/GetTable 会快速拒绝。</summary>
        internal bool IsShuttingDown => Volatile.Read(ref _shuttingDown) == 1;

        /// <summary>用配置委托创建客户端；内部会完成参数校验、连接、写泵与 Leader 装配。</summary>
        public static MRedisCacheClient Create(Action<MRedisCacheOptions> configure)
        {
            if (configure == null)
            {
                throw new ArgumentNullException(nameof(configure));
            }

            var options = new MRedisCacheOptions();
            configure(options);
            return Create(options);
        }

        /// <summary>用配置对象创建客户端；配置非法时 fail-fast。</summary>
        public static MRedisCacheClient Create(MRedisCacheOptions options)
        {
            if (options == null)
            {
                throw new ArgumentNullException(nameof(options));
            }

            options.Validate();
            return new MRedisCacheClient(options);
        }

        /// <summary>
        /// 获取（或懒创建）实体表。同一类型在客户端内只创建一个实例。
        /// 创建时会注册 Redis 实体名并订阅该实体的 sharded pub/sub channel。
        /// </summary>
        public CacheTable<T> GetTable<T>() where T : class, ICacheEntity, new()
        {
            if (IsShuttingDown)
            {
                throw new ObjectDisposedException(nameof(MRedisCacheClient));
            }

            var lazy = _tables.GetOrAdd(
                typeof(T),
                _ => new Lazy<ICacheTable>(
                    () => new CacheTable<T>(this),
                    LazyThreadSafetyMode.ExecutionAndPublication));

            return (CacheTable<T>)lazy.Value;
        }

        /// <summary>遍历已注册实体；Lazy 创建失败的表跳过并记日志，不影响其他表。</summary>
        internal IEnumerable<ICacheTable> GetTablesSnapshot()
        {
            foreach (var pair in _tables)
            {
                ICacheTable? table;
                try
                {
                    table = pair.Value.Value;
                }
                catch (Exception ex)
                {
                    Log.Warn("Resolve cache table failed: " + pair.Key.FullName, ex);
                    continue;
                }

                yield return table;
            }
        }

        /// <summary>L1 淘汰循环：按 L1.EvictScanIntervalMs 遍历所有表，清理过期/超量条目。</summary>
        private async Task EvictionLoopAsync(CancellationToken cancellationToken)
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    foreach (var table in GetTablesSnapshot())
                    {
                        table.EvictL1();
                    }
                }
                catch (Exception ex)
                {
                    Log.Warn("L1 eviction loop failed.", ex);
                }

                try
                {
                    await Task.Delay(Options.L1.EvictScanIntervalMs, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }

        /// <summary>
        /// workerId 解析：显式配置 → 本地文件 → Redis INCR（取模 1024）→ fail-fast/随机。
        /// 同机多实例时请显式配置不同 WorkerId，避免默认文件被多个进程共享。
        /// </summary>
        private int ResolveWorkerId()
        {
            var versionOptions = Options.Version;
            if (versionOptions.WorkerId.HasValue)
            {
                return versionOptions.WorkerId.Value;
            }

            var file = versionOptions.WorkerIdFile;
            if (string.IsNullOrWhiteSpace(file))
            {
                try
                {
                    file = Path.Combine(AppContext.BaseDirectory, "mrediscache.worker.id");
                }
                catch
                {
                    file = null;
                }
            }

            if (!string.IsNullOrEmpty(file) && TryReadWorkerId(file!, out var fileWorkerId))
            {
                Log.Info("workerId loaded from file: " + fileWorkerId);
                return fileWorkerId;
            }

            if (Redis.Enabled)
            {
                try
                {
                    var value = Redis
                        .IncrementAsync(KeySpace.WorkerIdKey)
                        .ConfigureAwait(false)
                        .GetAwaiter()
                        .GetResult();

                    var redisWorkerId = (int)((value % 1024 + 1024) % 1024);
                    if (!string.IsNullOrEmpty(file))
                    {
                        TryWriteWorkerId(file!, redisWorkerId);
                    }

                    Log.Info("workerId assigned by Redis: " + redisWorkerId);
                    return redisWorkerId;
                }
                catch (Exception ex)
                {
                    Log.Warn("Redis workerId allocation failed.", ex);
                }
            }

            if (versionOptions.FailFastIfNoWorkerId)
            {
                throw new InvalidOperationException(
                    "Cannot resolve workerId. Configure Version.WorkerId or Version.WorkerIdFile, " +
                    "or make Redis available for INCR allocation.");
            }

            var randomWorkerId = new Random(Guid.NewGuid().GetHashCode()).Next(0, 1024);
            Log.Alarm("No workerId source available; using random workerId " + randomWorkerId + ".");
            return randomWorkerId;
        }

        /// <summary>读取并校验 workerId 文件；不存在/非法/io 异常都返回 false。</summary>
        private static bool TryReadWorkerId(string file, out int workerId)
        {
            workerId = 0;
            try
            {
                if (!File.Exists(file))
                {
                    return false;
                }

                var text = File.ReadAllText(file).Trim();
                return int.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out workerId)
                       && workerId >= 0
                       && workerId <= 1023;
            }
            catch
            {
                return false;
            }
        }

        /// <summary>尽力持久化 workerId；失败只记日志，Redis INCR 已保证本次进程可用。</summary>
        private void TryWriteWorkerId(string file, int workerId)
        {
            try
            {
                var directory = Path.GetDirectoryName(file);
                if (!string.IsNullOrEmpty(directory))
                {
                    Directory.CreateDirectory(directory);
                }

                File.WriteAllText(file, workerId.ToString(CultureInfo.InvariantCulture));
            }
            catch (Exception ex)
            {
                Log.Warn("Persist workerId failed: " + file, ex);
            }
        }

        /// <summary>
        /// 优雅关闭：拒绝新写 → 停落库/Leader → 停订阅/刷新 → drain L1→L2 → 释放 DB/Redis。
        /// 总时长受 Shutdown.DrainBudgetMs 约束。
        /// </summary>
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            Volatile.Write(ref _shuttingDown, 1);
            var shutdownWatch = System.Diagnostics.Stopwatch.StartNew();

            try
            {
                _evictionCts.Cancel();
            }
            catch
            {
                // ignore
            }

            if (_flushWorker != null)
            {
                await _flushWorker.StopAsync(Options.Shutdown.FlushGraceMs).ConfigureAwait(false);
                _flushWorker.Dispose();
            }

            if (_leader != null)
            {
                await _leader.StopAsync().ConfigureAwait(false);
                _leader.Dispose();
            }

            foreach (var table in GetTablesSnapshot())
            {
                try
                {
                    table.Dispose();
                }
                catch
                {
                    // ignore
                }
            }

            if (WritePump != null)
            {
                var remaining = Options.Shutdown.DrainBudgetMs - (int)shutdownWatch.ElapsedMilliseconds;
                var drainMs = Math.Min(Options.Shutdown.ChannelDrainMs, Math.Max(1, remaining));
                await WritePump.StopAsync(drainMs).ConfigureAwait(false);
                WritePump.Dispose();
            }

            Database.Dispose();
            Redis.Dispose();
            _evictionCts.Dispose();
        }

        /// <summary>同步版本优雅关闭；内部等待 DisposeAsync 完成。</summary>
        public void Dispose()
        {
            DisposeAsync().GetAwaiter().GetResult();
        }
    }
}

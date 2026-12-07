using System;
using System.Threading;
using System.Threading.Tasks;
using MRedisCache.Internal;
using MRedisCache.Redis;
using StackExchange.Redis;

namespace MRedisCache.Persistence
{
    /// <summary>
    /// 单实例落库锁：
    /// 未持锁 → 每 RenewIntervalMs 尝试 SET NX PX；
    /// 持锁 → 独立循环续约，续约失败（锁过期被抢/Redis 异常）立即放弃 Leader 身份。
    /// 落库 Worker 只读取 IsLeader，不再自己抢锁，避免续约被慢查询拖住。
    /// </summary>
    internal sealed class LeaderElector : IDisposable
    {
        /// <summary>Redis 访问入口：抢锁、续约、释放锁。</summary>
        private readonly RedisHub _hub;

        /// <summary>全局 Leader 锁 key。</summary>
        private readonly RedisKey _lockKey;

        /// <summary>本进程唯一实例 ID（锁值），用于续约/释放时校验持有者。</summary>
        private readonly string _instanceId;

        /// <summary>
        /// Leader 锁的 TTL（毫秒）。抢锁使用 SET NX PX 写入该过期时间；
        /// 进程暂停超过 TTL 未续约时锁自动过期，其他实例可接管。
        /// 必须大于 RenewIntervalMs，给网络抖动和线程调度留余量。
        /// </summary>
        private readonly int _ttlMs;

        /// <summary>
        /// Leader 续约间隔（毫秒）。持锁期间每这么久用 Lua 校验 instanceId 并 PEXPIRE；
        /// 必须小于 TtlMs（默认 500ms vs 2000ms），否则锁会在下一次续约前过期。
        /// </summary>
        private readonly int _renewIntervalMs;

        /// <summary>
        /// 日志门面：记录抢锁成功、丢锁、Redis 异常等关键事件；
        /// 只打实例 ID/状态，不打印业务 payload。
        /// </summary>
        private readonly CacheLog _log;

        /// <summary>
        /// 指标：维护 IsLeader Gauge，并累计 LeaderAcquired / LeaderLost 次数，
        /// 供监控判断当前是否有落库 Leader、是否频繁切换。
        /// </summary>
        private readonly CacheMetrics _metrics;

        /// <summary>
        /// 选举/续约循环的取消源。StopAsync / Dispose 时 Cancel，
        /// 让 Task.Delay 和等待中的 Redis 调用尽快退出，避免关闭时挂住。
        /// </summary>
        private readonly CancellationTokenSource _cts = new CancellationTokenSource();

        /// <summary>
        /// 选举/续约后台任务。Start 时创建；非 null 表示已启动，用于实现幂等 Start；
        /// StopAsync 时等待该任务退出，确保释放锁前循环已停止。
        /// </summary>
        private Task? _loop;

        /// <summary>
        /// 当前是否为 Leader。只有抢锁成功且续约持续成功才为 true；
        /// 续约失败或 Redis 异常会立即置 false。FlushWorker 每轮读取该值，
        /// false 时停止落库。volatile 保证跨线程立即可见。
        /// </summary>
        private volatile bool _isLeader;

        /// <summary>
        /// Dispose 幂等标记：0=未释放，1=已释放。
        /// 用 Interlocked.Exchange 保证并发/重复 Dispose 只执行一次清理。
        /// </summary>
        private int _disposed;

        public LeaderElector(
            RedisHub hub,
            RedisKey lockKey,
            string instanceId,
            int ttlMs,
            int renewIntervalMs,
            CacheLog log,
            CacheMetrics metrics)
        {
            _hub = hub;
            _lockKey = lockKey;
            _instanceId = instanceId;
            _ttlMs = ttlMs;
            _renewIntervalMs = renewIntervalMs;
            _log = log;
            _metrics = metrics;
        }

        /// <summary>当前是否为 Leader；落库 Worker 每轮检查。</summary>
        public bool IsLeader => _isLeader;

        /// <summary>启动选举/续约循环（幂等）。</summary>
        public void Start()
        {
            if (_loop != null)
            {
                return;
            }

            _loop = Task.Run(() => RunAsync(_cts.Token));
        }

        /// <summary>选举/续约循环：未持锁则抢锁，已持锁则续约；异常或续约失败都立即降级为 Follower。</summary>
        private async Task RunAsync(CancellationToken cancellationToken)
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    if (!_isLeader)
                    {
                        var acquired = await _hub
                            .TryAcquireLeaderAsync(_lockKey, _instanceId, _ttlMs)
                            .ConfigureAwait(false);

                        if (acquired)
                        {
                            _isLeader = true;
                            _metrics.SetIsLeader(true);
                            _metrics.IncLeaderAcquired();
                            _log.Info("Cache leader acquired by " + _instanceId + ".");
                        }
                    }
                    else
                    {
                        var renewed = await _hub
                            .RenewLeaderAsync(_lockKey, _instanceId, _ttlMs)
                            .ConfigureAwait(false);

                        if (!renewed)
                        {
                            _isLeader = false;
                            _metrics.SetIsLeader(false);
                            _metrics.IncLeaderLost();
                            _log.Warn("Cache leader lock lost by " + _instanceId + "; persistence paused.");
                        }
                    }
                }
                catch (Exception ex)
                {
                    _hub.ReportFailure(ex);
                    if (_isLeader)
                    {
                        _isLeader = false;
                        _metrics.SetIsLeader(false);
                        _metrics.IncLeaderLost();
                        _log.Warn("Cache leader renewal failed; persistence paused.", ex);
                    }
                }

                try
                {
                    await Task.Delay(_renewIntervalMs, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }

        /// <summary>停止循环；若仍持锁，用 Lua 校验 instanceId 后释放，避免误删新 Leader 的锁。</summary>
        public async Task StopAsync()
        {
            try
            {
                _cts.Cancel();
            }
            catch
            {
                // ignore
            }

            var loop = _loop;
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

            if (_isLeader)
            {
                _isLeader = false;
                _metrics.SetIsLeader(false);
                try
                {
                    await _hub.ReleaseLeaderAsync(_lockKey, _instanceId).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    _log.Warn("Cache leader release failed.", ex);
                }
            }
        }

        /// <summary>释放取消源；调用前应先 StopAsync 释放锁。</summary>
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

            _cts.Dispose();
        }
    }
}

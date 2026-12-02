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
        private readonly RedisHub _hub;

        /// <summary>全局 Leader 锁 key。</summary>
        private readonly RedisKey _lockKey;

        /// <summary>本进程唯一实例 ID（锁值），用于续约/释放时校验持有者。</summary>
        private readonly string _instanceId;

        private readonly int _ttlMs;
        private readonly int _renewIntervalMs;
        private readonly CacheLog _log;
        private readonly CacheMetrics _metrics;
        private readonly CancellationTokenSource _cts = new CancellationTokenSource();

        private Task? _loop;
        private volatile bool _isLeader;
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

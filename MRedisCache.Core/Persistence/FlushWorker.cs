using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using MRedisCache.Internal;

namespace MRedisCache.Persistence
{
    /// <summary>
    /// 落库调度器：只有 Leader 跑这个循环，按 BatchIntervalMs 逐实体调用 FlushDirtyAsync。
    /// 真正的取脏 key/读 L2/写 DB/ZREM 在 CacheTable 内完成；DB 熔断打开时本轮整体跳过。
    /// </summary>
    internal sealed class FlushWorker : IDisposable
    {
        /// <summary>取当前已注册实体表的快照回调。</summary>
        private readonly Func<IEnumerable<ICacheTable>> _tables;

        private readonly LeaderElector _leader;
        private readonly L3CircuitBreaker _breaker;
        private readonly int _intervalMs;
        private readonly CacheLog _log;
        private readonly CancellationTokenSource _cts = new CancellationTokenSource();

        private Task? _loop;
        private int _disposed;

        public FlushWorker(
            Func<IEnumerable<ICacheTable>> tables,
            LeaderElector leader,
            L3CircuitBreaker breaker,
            MRedisCacheOptions options,
            CacheLog log)
        {
            _tables = tables;
            _leader = leader;
            _breaker = breaker;
            _intervalMs = options.Flush.BatchIntervalMs;
            _log = log;
        }

        /// <summary>启动落库循环（幂等）。</summary>
        public void Start()
        {
            if (_loop != null)
            {
                return;
            }

            _loop = Task.Run(() => RunAsync(_cts.Token));
        }

        /// <summary>
        /// 循环体：Leader 且 DB 熔断允许时才遍历实体落库；
        /// 单个实体异常只记录并继续下一个，不让一张表拖垮其他表。
        /// </summary>
        private async Task RunAsync(CancellationToken cancellationToken)
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    if (_leader.IsLeader && _breaker.AllowRequest())
                    {
                        foreach (var table in _tables())
                        {
                            if (cancellationToken.IsCancellationRequested)
                            {
                                break;
                            }

                            try
                            {
                                await table.FlushDirtyAsync(cancellationToken).ConfigureAwait(false);
                            }
                            catch (OperationCanceledException)
                            {
                                return;
                            }
                            catch (Exception ex)
                            {
                                _breaker.ReportFailure();
                                _log.Warn("Flush table failed: " + table.EntityName + " " + ex.Message, ex);
                            }
                        }
                    }
                }
                catch (Exception ex)
                {
                    _log.Error("Flush worker loop error.", ex);
                }

                try
                {
                    await Task.Delay(_intervalMs, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }

        /// <summary>停止循环，并给当前批最多 graceMs 的完成时间。</summary>
        public async Task StopAsync(int graceMs)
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
                    await AsyncCompat.WaitAsync(loop, Math.Max(1, graceMs), CancellationToken.None).ConfigureAwait(false);
                }
                catch
                {
                    // ignore
                }
            }
        }

        /// <summary>释放取消源；调用前应先 StopAsync 等待当前批。</summary>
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

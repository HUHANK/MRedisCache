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
        /// <summary>取当前已注册实体表的快照回调；每轮重新获取，支持运行期新增实体。</summary>
        private readonly Func<IEnumerable<ICacheTable>> _tables;

        /// <summary>
        /// Leader 选举器。每轮读取 IsLeader：false 时整轮跳过落库，
        /// 确保任意时刻只有一个实例执行 L2→L3。
        /// </summary>
        private readonly LeaderElector _leader;

        /// <summary>
        /// L3 熔断器。AllowRequest=false（Open 窗口内）时整轮跳过，
        /// 保留 dirty 队列，避免 DB 故障时反复重试打满线程。
        /// </summary>
        private readonly L3CircuitBreaker _breaker;

        /// <summary>
        /// 落库轮询间隔（毫秒）。越小 DB 时效越好，但空转/DB 压力越高；
        /// 默认 200ms，配合 BatchSize 满足 &lt;3s 目标。
        /// </summary>
        private readonly int _intervalMs;

        /// <summary>日志门面：记录 Leader 切换、单实体落库异常、循环异常。</summary>
        private readonly CacheLog _log;

        /// <summary>
        /// 落库循环取消源。StopAsync 时 Cancel，使 Task.Delay 与 Redis/DB 等待
        /// 尽快返回；Dispose 时再释放。
        /// </summary>
        private readonly CancellationTokenSource _cts = new CancellationTokenSource();

        /// <summary>
        /// 落库后台任务。Start 时创建；非 null 表示已启动，用于实现幂等 Start；
        /// StopAsync 时等待该任务退出，给当前批留 graceMs 完成时间。
        /// </summary>
        private Task? _loop;

        /// <summary>
        /// Dispose 幂等标记：0=未释放，1=已释放。
        /// 用 Interlocked.Exchange 保证重复/并发 Dispose 只执行一次清理。
        /// </summary>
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

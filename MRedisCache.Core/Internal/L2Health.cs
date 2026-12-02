using System;
using System.Threading;

namespace MRedisCache.Internal
{
    /// <summary>
    /// L2 健康状态：
    /// Normal（连续失败 &lt; 阈值）→ Degraded（失败达到阈值，持续 DegradeDurationMs）→ 到期自动回到 Normal。
    /// 降级期间读路径跳过 L2 直接走 L3；写仍进入写泵重试，不丢 L1。
    /// 任意一次 Redis 成功（写成功/连接恢复）会立即清零失败计数并恢复 Normal。
    /// </summary>
    internal sealed class L2Health
    {
        private readonly int _failThreshold;
        private readonly long _degradeDurationTicks;
        private readonly CacheMetrics? _metrics;
        private int _failures;
        private int _degraded;
        private long _degradedUntilTicks;

        /// <summary>创建健康状态机；metrics 非空时同步公开指标。</summary>
        public L2Health(int failThreshold, int degradeDurationMs, CacheMetrics? metrics = null)
        {
            _failThreshold = failThreshold;
            _degradeDurationTicks = (long)degradeDurationMs * TimeSpan.TicksPerMillisecond;
            _metrics = metrics;
        }

        /// <summary>当前是否处于降级；降级窗口到期后读取会顺带复位状态。</summary>
        public bool IsDegraded
        {
            get
            {
                if (Volatile.Read(ref _degraded) == 0)
                {
                    return false;
                }

                if (DateTime.UtcNow.Ticks < Interlocked.Read(ref _degradedUntilTicks))
                {
                    return true;
                }

                Interlocked.Exchange(ref _degraded, 0);
                Interlocked.Exchange(ref _failures, 0);
                _metrics?.SetL2Degraded(false);
                return false;
            }
        }

        /// <summary>记录一次 L2 失败；达到阈值后进入降级窗口。</summary>
        public void ReportFailure()
        {
            var failures = Interlocked.Increment(ref _failures);
            if (failures < _failThreshold)
            {
                return;
            }

            Volatile.Write(ref _degraded, 1);
            Interlocked.Exchange(
                ref _degradedUntilTicks,
                DateTime.UtcNow.Ticks + _degradeDurationTicks);
            _metrics?.SetL2Degraded(true);
        }

        /// <summary>记录一次 L2 成功；立即恢复 Normal 并清空失败计数。</summary>
        public void ReportSuccess()
        {
            Interlocked.Exchange(ref _failures, 0);
            Interlocked.Exchange(ref _degraded, 0);
            Interlocked.Exchange(ref _degradedUntilTicks, 0);
            _metrics?.SetL2Degraded(false);
        }
    }
}

using System;
using System.Threading;

namespace MRedisCache.Internal
{
    /// <summary>
    /// L3 熔断器：
    /// Closed（正常）→ 连续失败达到阈值 → Open（OpenMs 内读路径快速返回 null、落库暂停）
    /// → 到期后半开放行探测 → 成功回 Closed / 失败重新 Open。
    /// 只对连接/超时/死锁等瞬时错误计数，约束类错误由落库层按单 key 重试/死信。
    /// </summary>
    internal sealed class L3CircuitBreaker
    {
        /// <summary>连续瞬时失败达到该次数后打开熔断。</summary>
        private readonly int _failThreshold;

        /// <summary>熔断打开持续时间（Ticks），构造时由毫秒换算，运行期不变。</summary>
        private readonly long _openDurationTicks;

        /// <summary>连续瞬时失败计数，Interlocked 更新；成功时清零。</summary>
        private int _failures;

        /// <summary>打开标记：0=Closed，1=Open；volatile 保证读/落库路径立即可见。</summary>
        private int _open;

        /// <summary>打开截止时间（UTC Ticks）；到期后允许半开探测。</summary>
        private long _openUntilTicks;

        /// <summary>创建熔断器；连续失败达到 failThreshold 后打开 openDurationMs。</summary>
        public L3CircuitBreaker(int failThreshold, int openDurationMs)
        {
            _failThreshold = failThreshold;
            _openDurationTicks = (long)openDurationMs * TimeSpan.TicksPerMillisecond;
        }

        /// <summary>熔断是否处于打开状态（窗口内）。</summary>
        public bool IsOpen
        {
            get
            {
                if (Volatile.Read(ref _open) == 0)
                {
                    return false;
                }

                return DateTime.UtcNow.Ticks < Interlocked.Read(ref _openUntilTicks);
            }
        }

        /// <summary>是否允许发起 L3 请求；Open 窗口到期后放行半开探测。</summary>
        public bool AllowRequest()
        {
            if (Volatile.Read(ref _open) == 0)
            {
                return true;
            }

            // Open 窗口已过，放行半开探测；失败会重新打开，成功会关闭。
            return DateTime.UtcNow.Ticks >= Interlocked.Read(ref _openUntilTicks);
        }

        /// <summary>L3 成功：清零失败计数并关闭熔断。</summary>
        public void ReportSuccess()
        {
            Interlocked.Exchange(ref _failures, 0);
            Interlocked.Exchange(ref _open, 0);
            Interlocked.Exchange(ref _openUntilTicks, 0);
        }

        /// <summary>L3 瞬时失败：达到阈值后打开熔断。</summary>
        public void ReportFailure()
        {
            var failures = Interlocked.Increment(ref _failures);
            if (failures < _failThreshold)
            {
                return;
            }

            Volatile.Write(ref _open, 1);
            Interlocked.Exchange(
                ref _openUntilTicks,
                DateTime.UtcNow.Ticks + _openDurationTicks);
        }
    }
}

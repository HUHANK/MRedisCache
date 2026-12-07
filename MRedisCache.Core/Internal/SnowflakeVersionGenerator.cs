using System;
using System.Threading;

namespace MRedisCache.Internal
{
    /// <summary>
    /// 雪花版本：41bit 毫秒 + 10bit workerId + 12bit 序号。
    /// 位布局：[ 41bit 毫秒差 | 10bit workerId | 12bit 序号 ]，共 63bit，始终为正 long。
    /// 仅用于生成；L1/L2 比较直接按 long，Lua 中按十进制字符串比较，避免 double 精度丢失。
    /// </summary>
    internal sealed class SnowflakeVersionGenerator
    {
        /// <summary>自定义纪元：2024-01-01 00:00:00 UTC，41bit 毫秒可用约 69 年。</summary>
        private const long EpochMs = 1704067200000L;

        /// <summary>workerId 位数（10bit，0-1023）。</summary>
        private const int WorkerBits = 10;

        /// <summary>同毫秒序号位数（12bit，0-4095）。</summary>
        private const int SequenceBits = 12;

        /// <summary>同毫秒最大序号；用尽后等待下一毫秒。</summary>
        private const long MaxSequence = (1L << SequenceBits) - 1;

        /// <summary>
        /// 生成锁。Next() 需要原子地读/更新 _lastMs 与 _sequence，
        /// 保证同一实例内版本严格单调、同毫秒序号不重复。
        /// </summary>
        private readonly object _gate = new object();

        /// <summary>允许的时钟回拨毫秒；超过该值直接抛异常，避免生成乱序版本。</summary>
        private readonly int _clockBackwardToleranceMs;

        /// <summary>上一次生成使用的毫秒时间戳；-1 表示尚未生成。</summary>
        private long _lastMs = -1;

        /// <summary>当前毫秒内已使用的序号；换毫秒时归零。</summary>
        private long _sequence;

        /// <summary>创建生成器；workerId 必须在 0-1023，容忍回拨不能为负。</summary>
        public SnowflakeVersionGenerator(int workerId, int clockBackwardToleranceMs)
        {
            if (workerId < 0 || workerId > 1023)
            {
                throw new ArgumentOutOfRangeException(nameof(workerId));
            }

            if (clockBackwardToleranceMs < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(clockBackwardToleranceMs));
            }

            WorkerId = workerId;
            _clockBackwardToleranceMs = clockBackwardToleranceMs;
        }

        /// <summary>本实例的 workerId（0-1023）。</summary>
        public int WorkerId { get; }

        /// <summary>
        /// 生成下一个版本。保证同一实例内单调递增。
        /// - 时钟小幅回拨（≤ 容忍值）：沿用上次毫秒并继续递增序号；
        /// - 时钟大幅回拨：直接抛异常，避免生成乱序版本；
        /// - 同毫秒 4096 个序号用尽：自旋等待下一毫秒。
        /// </summary>
        public long Next()
        {
            lock (_gate)
            {
                var now = CurrentMs();
                if (now < _lastMs)
                {
                    var backward = _lastMs - now;
                    if (backward > _clockBackwardToleranceMs)
                    {
                        throw new InvalidOperationException(
                            "System clock moved backward by " + backward + "ms; refusing to generate version.");
                    }

                    // 小幅回拨：把时间钉在上一毫秒，靠序号继续保证单调。
                    now = _lastMs;
                }

                if (now == _lastMs)
                {
                    _sequence++;
                    if (_sequence > MaxSequence)
                    {
                        // 当前毫秒序号耗尽，等到下一毫秒重新从 0 开始。
                        while (true)
                        {
                            now = CurrentMs();
                            if (now > _lastMs)
                            {
                                break;
                            }

                            Thread.Sleep(1);
                        }

                        _sequence = 0;
                    }
                }
                else
                {
                    _sequence = 0;
                }

                _lastMs = now;
                return ((now - EpochMs) << (WorkerBits + SequenceBits))
                       | ((long)WorkerId << SequenceBits)
                       | _sequence;
            }
        }

        private static long CurrentMs()
        {
            return DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        }
    }
}

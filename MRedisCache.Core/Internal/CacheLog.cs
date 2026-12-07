using System;

namespace MRedisCache.Internal
{
    /// <summary>
    /// 日志/告警门面：统一吞掉回调异常，保证日志组件故障不影响缓存主流程。
    /// 约定不打印 payload，只打实体名/主键/版本。
    /// </summary>
    internal sealed class CacheLog
    {
        /// <summary>
        /// 用户日志回调；null 表示不输出。所有调用都包在 try/catch 中，
        /// 日志组件自身异常不会影响缓存读写。
        /// </summary>
        private readonly Action<CacheLogLevel, string, Exception?>? _sink;

        /// <summary>
        /// 用户告警回调；null 表示不告警。触发时会先写 Error 日志，
        /// 再调用该回调，回调异常同样被吞掉。
        /// </summary>
        private readonly Action<string>? _alarm;

        public CacheLog(MRedisCacheOptions options)
        {
            _sink = options.Log;
            _alarm = options.Alarm;
        }

        /// <summary>写 Debug 日志。</summary>
        public void Debug(string message)
        {
            Write(CacheLogLevel.Debug, message, null);
        }

        /// <summary>写 Info 日志。</summary>
        public void Info(string message)
        {
            Write(CacheLogLevel.Info, message, null);
        }

        /// <summary>写 Warn 日志。</summary>
        public void Warn(string message, Exception? exception = null)
        {
            Write(CacheLogLevel.Warn, message, exception);
        }

        /// <summary>写 Error 日志。</summary>
        public void Error(string message, Exception? exception = null)
        {
            Write(CacheLogLevel.Error, message, exception);
        }

        /// <summary>告警：写 Error 日志并调用 Alarm 回调（回调异常被吞掉）。</summary>
        public void Alarm(string message, Exception? exception = null)
        {
            Write(CacheLogLevel.Error, message, exception);
            try
            {
                _alarm?.Invoke(message);
            }
            catch
            {
                // 告警回调异常不能影响主流程。
            }
        }

        private void Write(CacheLogLevel level, string message, Exception? exception)
        {
            var sink = _sink;
            if (sink == null)
            {
                return;
            }

            try
            {
                sink(level, message, exception);
            }
            catch
            {
                // 日志回调异常不能影响主流程。
            }
        }
    }
}

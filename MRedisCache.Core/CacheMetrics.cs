using System.Threading;

namespace MRedisCache
{
    /// <summary>
    /// 轻量指标。所有计数通过 Interlocked 更新，可直接并发读取。
    /// </summary>
    public sealed class CacheMetrics
    {
        // 所有 long 计数都通过 Interlocked.Read/Increment/Add 访问：
        // - 保证 32 位平台上的 64 位读写原子性；
        // - 提供跨线程可见性，无需锁。
        // 两个 int 是 0/1 Gauge，用 Volatile.Read/Write。

        // L1 读
        private long _l1Hits;
        private long _l1Misses;

        // L2 读
        private long _l2Hits;
        private long _l2Misses;

        // L2 写泵
        private long _l2WriteAttempts;
        private long _l2WriteSuccess;
        private long _l2WriteRejected;
        private long _l2WriteFailed;

        // L3 读
        private long _l3Reads;
        private long _l3Hits;
        private long _l3Misses;
        private long _l3Failures;

        // L2→L3 落库
        private long _flushSuccess;
        private long _flushFailure;
        private long _deadLetters;

        // pub/sub 回拉
        private long _refreshEnqueued;
        private long _refreshDropped;
        private long _pubSubMessages;

        // Leader 选举
        private long _leaderAcquired;
        private long _leaderLost;

        // Gauge
        private long _pendingKeys;
        private int _l2Degraded;
        private int _isLeader;

        /// <summary>L1 命中次数。</summary>
        public long L1Hits => Interlocked.Read(ref _l1Hits);

        /// <summary>L1 未命中次数（含过期条目）。</summary>
        public long L1Misses => Interlocked.Read(ref _l1Misses);

        /// <summary>L2 命中次数。</summary>
        public long L2Hits => Interlocked.Read(ref _l2Hits);

        /// <summary>L2 未命中次数。</summary>
        public long L2Misses => Interlocked.Read(ref _l2Misses);

        /// <summary>L2 写脚本尝试次数（按 key 计）。</summary>
        public long L2WriteAttempts => Interlocked.Read(ref _l2WriteAttempts);

        /// <summary>L2 写入成功次数。</summary>
        public long L2WriteSuccess => Interlocked.Read(ref _l2WriteSuccess);

        /// <summary>L2 拒绝的过期版本次数（L2 已有更高版本）。</summary>
        public long L2WriteRejected => Interlocked.Read(ref _l2WriteRejected);

        /// <summary>L2 写入失败次数（连接/超时/脚本错误）。</summary>
        public long L2WriteFailed => Interlocked.Read(ref _l2WriteFailed);

        /// <summary>L3 查询次数。</summary>
        public long L3Reads => Interlocked.Read(ref _l3Reads);

        /// <summary>L3 命中次数。</summary>
        public long L3Hits => Interlocked.Read(ref _l3Hits);

        /// <summary>L3 未命中次数。</summary>
        public long L3Misses => Interlocked.Read(ref _l3Misses);

        /// <summary>L3 查询异常次数。</summary>
        public long L3Failures => Interlocked.Read(ref _l3Failures);

        /// <summary>落库成功的 key 次数（含重复落库）。</summary>
        public long FlushSuccess => Interlocked.Read(ref _flushSuccess);

        /// <summary>落库失败的 key 次数。</summary>
        public long FlushFailure => Interlocked.Read(ref _flushFailure);

        /// <summary>进入死信 ZSET 的 key 次数。</summary>
        public long DeadLetters => Interlocked.Read(ref _deadLetters);

        /// <summary>已排入回拉队列的消息数。</summary>
        public long RefreshEnqueued => Interlocked.Read(ref _refreshEnqueued);

        /// <summary>因队列满或重试耗尽而丢弃的回拉数。</summary>
        public long RefreshDropped => Interlocked.Read(ref _refreshDropped);

        /// <summary>收到的 pub/sub 消息数（含本实例回声）。</summary>
        public long PubSubMessages => Interlocked.Read(ref _pubSubMessages);

        /// <summary>本实例获取 Leader 的次数。</summary>
        public long LeaderAcquired => Interlocked.Read(ref _leaderAcquired);

        /// <summary>本实例丢失 Leader 的次数。</summary>
        public long LeaderLost => Interlocked.Read(ref _leaderLost);

        /// <summary>当前待刷 L2 的 key 数（Gauge）。</summary>
        public long PendingKeys => Interlocked.Read(ref _pendingKeys);

        /// <summary>L2 是否处于降级状态（Gauge）。</summary>
        public bool L2Degraded => Volatile.Read(ref _l2Degraded) == 1;

        /// <summary>本实例当前是否为落库 Leader（Gauge）。</summary>
        public bool IsLeader => Volatile.Read(ref _isLeader) == 1;

        internal void IncL1Hit() => Interlocked.Increment(ref _l1Hits);
        internal void IncL1Miss() => Interlocked.Increment(ref _l1Misses);
        internal void IncL2Hit() => Interlocked.Increment(ref _l2Hits);
        internal void IncL2Miss() => Interlocked.Increment(ref _l2Misses);
        internal void AddL2WriteAttempts(int count) => Interlocked.Add(ref _l2WriteAttempts, count);
        internal void IncL2WriteSuccess() => Interlocked.Increment(ref _l2WriteSuccess);
        internal void IncL2WriteRejected() => Interlocked.Increment(ref _l2WriteRejected);
        internal void IncL2WriteFailed() => Interlocked.Increment(ref _l2WriteFailed);
        internal void AddL2WriteFailed(int count) => Interlocked.Add(ref _l2WriteFailed, count);
        internal void IncL3Read() => Interlocked.Increment(ref _l3Reads);
        internal void IncL3Hit() => Interlocked.Increment(ref _l3Hits);
        internal void IncL3Miss() => Interlocked.Increment(ref _l3Misses);
        internal void IncL3Failure() => Interlocked.Increment(ref _l3Failures);
        internal void AddFlushSuccess(int count) => Interlocked.Add(ref _flushSuccess, count);
        internal void AddFlushFailure(int count) => Interlocked.Add(ref _flushFailure, count);
        internal void IncDeadLetter() => Interlocked.Increment(ref _deadLetters);
        internal void IncRefreshEnqueued() => Interlocked.Increment(ref _refreshEnqueued);
        internal void IncRefreshDropped() => Interlocked.Increment(ref _refreshDropped);
        internal void AddRefreshDropped(int count) => Interlocked.Add(ref _refreshDropped, count);
        internal void IncPubSubMessage() => Interlocked.Increment(ref _pubSubMessages);
        internal void IncLeaderAcquired() => Interlocked.Increment(ref _leaderAcquired);
        internal void IncLeaderLost() => Interlocked.Increment(ref _leaderLost);
        internal void SetPendingKeys(long value) => Interlocked.Exchange(ref _pendingKeys, value);
        internal void SetL2Degraded(bool value) => Volatile.Write(ref _l2Degraded, value ? 1 : 0);
        internal void SetIsLeader(bool value) => Volatile.Write(ref _isLeader, value ? 1 : 0);
    }
}

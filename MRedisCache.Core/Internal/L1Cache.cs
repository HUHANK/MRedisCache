using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;

namespace MRedisCache.Internal
{
    /// <summary>L1 条目的待处理类型。</summary>
    internal enum PendingKind : byte
    {
        /// <summary>无待处理；可被 TTL/LRU 淘汰。</summary>
        None = 0,

        /// <summary>本地写尚未确认刷到 L2；禁止淘汰。</summary>
        Dirty = 1,

        /// <summary>来自 DB 的回填尚未刷到 L2；仅用于追踪，淘汰后最多再查一次 DB。</summary>
        Backfill = 2
    }

    /// <summary>
    /// L1 条目：不可变信封 + 可反序列化对象 + 待处理标志 + 绝对过期/访问时间。
    /// 除 LastAccessTicks 外均为不可变字段，替换时整体换引用，读线程不会看到半更新状态。
    /// </summary>
    internal sealed class L1Entry<T> where T : class
    {
        public L1Entry(T? value, CacheEnvelope envelope, PendingKind pending, long expireAtTicks)
        {
            Value = value;
            Envelope = envelope;
            Pending = pending;
            ExpireAtTicks = expireAtTicks;
            LastAccessTicks = DateTime.UtcNow.Ticks;
        }

        /// <summary>已反序列化对象；tombstone 为 null。</summary>
        public T? Value { get; }

        /// <summary>版本 + 删除标记 + 原始载荷（用于 L2 回写）。</summary>
        public CacheEnvelope Envelope { get; }

        /// <summary>待处理类型；Pending 条目不能被淘汰。</summary>
        public PendingKind Pending { get; }

        /// <summary>绝对过期时间（Ticks）；写入/远端应用时设置，读不续期。</summary>
        public long ExpireAtTicks { get; }

        /// <summary>最近访问时间（Ticks），仅用于近似 LRU 淘汰。</summary>
        public long LastAccessTicks;

        /// <summary>是否已过期。Pending 条目永不过期。</summary>
        public bool IsExpired(long nowTicks)
        {
            return Pending == PendingKind.None && nowTicks >= ExpireAtTicks;
        }
    }

    /// <summary>
    /// 单实体 L1 缓存。读无锁；版本 CAS；Pending 条目不参与 TTL/LRU 淘汰。
    /// </summary>
    internal sealed class L1Cache<T> where T : class
    {
        /// <summary>
        /// 本地条目表：key=实体主键/联合 key，value=不可变 L1Entry。
        /// 读无锁；写用 TryUpdate/TryAdd 的引用 CAS，替换时整体换 Entry。
        /// </summary>
        private readonly ConcurrentDictionary<string, L1Entry<T>> _entries =
            new ConcurrentDictionary<string, L1Entry<T>>();

        /// <summary>最大条目数；仅用于后台淘汰阈值，不影响写入。</summary>
        private readonly int _maxEntries;

        /// <summary>绝对 TTL（Ticks）；写入/远端应用时计算过期时间，读不续期。</summary>
        private readonly long _ttlTicks;

        /// <summary>超容量时淘汰到的目标百分比（例如 80 表示降到 80%）。</summary>
        private readonly int _evictToPercent;

        /// <summary>
        /// 淘汰扫描互斥标记：0=空闲，1=正在扫描。
        /// 用 Interlocked.CompareExchange 防止多个后台线程同时排序/删除。
        /// </summary>
        private int _evicting;

        /// <summary>创建 L1；参数来自 MRedisCacheOptions.L1，构造后不再变化。</summary>
        public L1Cache(L1Options options)
        {
            _maxEntries = options.MaxEntries;
            _ttlTicks = (long)options.TtlSeconds * TimeSpan.TicksPerSecond;
            _evictToPercent = options.EvictToPercent;
        }

        /// <summary>当前条目数（含 tombstone）。</summary>
        public int Count => _entries.Count;

        /// <summary>
        /// 无锁读取。过期条目视为 miss，但不在这里删除（避免读线程写 map），由后台淘汰清理。
        /// 命中时更新 LastAccessTicks 供近似 LRU 使用。
        /// </summary>
        public bool TryGet(string id, out L1Entry<T> entry)
        {
            if (_entries.TryGetValue(id, out entry!))
            {
                var now = DateTime.UtcNow.Ticks;
                if (entry.IsExpired(now))
                {
                    entry = null!;
                    return false;
                }

                Interlocked.Exchange(ref entry.LastAccessTicks, now);
                return true;
            }

            entry = null!;
            return false;
        }

        /// <summary>
        /// 本地写：仅更高版本替换。返回 false 表示本地已有更高版本（时钟异常等），调用方应视为 Superseded。
        /// </summary>
        public bool SetLocal(string id, T? value, CacheEnvelope envelope, PendingKind pending)
        {
            var now = DateTime.UtcNow.Ticks;
            var newEntry = new L1Entry<T>(value, envelope, pending, now + _ttlTicks);

            while (true)
            {
                if (_entries.TryGetValue(id, out var existing))
                {
                    if (!existing.IsExpired(now) && envelope.Version <= existing.Envelope.Version)
                    {
                        return false;
                    }

                    if (_entries.TryUpdate(id, newEntry, existing))
                    {
                        return true;
                    }
                }
                else if (_entries.TryAdd(id, newEntry))
                {
                    return true;
                }
            }
        }

        /// <summary>
        /// 远端应用：版本 >= 本地才覆盖。
        /// </summary>
        public bool ApplyRemote(string id, T? value, CacheEnvelope envelope)
        {
            var now = DateTime.UtcNow.Ticks;
            var newEntry = new L1Entry<T>(value, envelope, PendingKind.None, now + _ttlTicks);

            while (true)
            {
                if (_entries.TryGetValue(id, out var existing))
                {
                    if (!existing.IsExpired(now) && envelope.Version < existing.Envelope.Version)
                    {
                        return false;
                    }

                    if (_entries.TryUpdate(id, newEntry, existing))
                    {
                        return true;
                    }
                }
                else if (_entries.TryAdd(id, newEntry))
                {
                    return true;
                }
            }
        }

        /// <summary>
        /// L2 写入成功后清除 Pending；仅当 L1 仍是写入时的版本才清。
        /// </summary>
        public bool ClearPending(string id, long version)
        {
            var now = DateTime.UtcNow.Ticks;

            while (true)
            {
                if (!_entries.TryGetValue(id, out var existing))
                {
                    return false;
                }

                if (existing.Envelope.Version != version)
                {
                    return false;
                }

                var newEntry = new L1Entry<T>(existing.Value, existing.Envelope, PendingKind.None, now + _ttlTicks);
                if (_entries.TryUpdate(id, newEntry, existing))
                {
                    return true;
                }
            }
        }

        /// <summary>读取本地版本（不判断过期），用于收到远端消息时快速判断是否需要回拉。</summary>
        public bool TryGetVersion(string id, out long version)
        {
            if (_entries.TryGetValue(id, out var entry))
            {
                version = entry.Envelope.Version;
                return true;
            }

            version = 0;
            return false;
        }

        /// <summary>删除本地条目（失效消息/强制回拉时使用）。</summary>
        public void Remove(string id)
        {
            _entries.TryRemove(id, out _);
        }

        /// <summary>清空本地缓存（诊断/测试用）。</summary>
        public void Clear()
        {
            _entries.Clear();
        }

        /// <summary>
        /// 后台淘汰：
        /// 1) 先删除绝对过期的非 Pending 条目；
        /// 2) 仍超容量时按 LastAccessTicks 淘汰非 Pending 条目到 EvictToPercent。
        /// Pending 条目（尚未刷到 L2 的本地写）永远不会被淘汰。
        /// 用 _evicting 保证同一时刻只有一个淘汰扫描，避免多线程重复排序。
        /// </summary>
        public void EvictIfNeeded()
        {
            if (Interlocked.CompareExchange(ref _evicting, 1, 0) != 0)
            {
                return;
            }

            try
            {
                var now = DateTime.UtcNow.Ticks;

                foreach (var pair in _entries)
                {
                    if (pair.Value.IsExpired(now))
                    {
                        _entries.TryRemove(pair.Key, out _);
                    }
                }

                if (_entries.Count <= _maxEntries)
                {
                    return;
                }

                var target = Math.Max(1, _maxEntries * _evictToPercent / 100);
                var candidates = _entries
                    .Where(static p => p.Value.Pending == PendingKind.None)
                    .OrderBy(static p => p.Value.LastAccessTicks)
                    .ToList();

                foreach (var pair in candidates)
                {
                    if (_entries.Count <= target)
                    {
                        break;
                    }

                    _entries.TryRemove(pair.Key, out _);
                }
            }
            finally
            {
                Interlocked.Exchange(ref _evicting, 0);
            }
        }
    }
}

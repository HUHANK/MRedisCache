using System;

namespace MRedisCache
{
    /// <summary>
    /// 缓存信封：Version + Delete + Payload。L1/L2 共用。
    /// </summary>
    public sealed class CacheEnvelope
    {
        /// <summary>空载荷共享实例，避免每次 tombstone 重复分配数组。</summary>
        private static readonly byte[] EmptyPayload = Array.Empty<byte>();

        /// <summary>创建缓存信封。</summary>
        /// <param name="version">雪花版本号；只有更高版本才能覆盖 L2/L3。</param>
        /// <param name="delete">true 表示 tombstone（删除标记），此时 Payload 为空。</param>
        /// <param name="payload">MessagePack 序列化后的实体；tombstone 传 null 即可。</param>
        public CacheEnvelope(long version, bool delete, byte[]? payload)
        {
            Version = version;
            Delete = delete;
            Payload = payload ?? EmptyPayload;
        }

        /// <summary>版本号（雪花 long）。</summary>
        public long Version { get; }

        /// <summary>是否为删除 tombstone。</summary>
        public bool Delete { get; }

        /// <summary>MessagePack 实体载荷；tombstone 时为空数组。</summary>
        public byte[] Payload { get; }

        /// <summary>创建指定版本的删除 tombstone。</summary>
        public static CacheEnvelope Tombstone(long version)
        {
            return new CacheEnvelope(version, true, EmptyPayload);
        }
    }
}

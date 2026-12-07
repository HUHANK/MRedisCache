using System;
using System.Buffers.Binary;
using System.Text;

namespace MRedisCache.Internal
{
    /// <summary>pub/sub 消息操作码。</summary>
    internal static class CacheOps
    {
        /// <summary>新增/更新：接收方按版本回拉 L2。</summary>
        public const byte Upsert = 1;

        /// <summary>删除：接收方直接落 tombstone，不回拉。</summary>
        public const byte Delete = 2;

        /// <summary>仅失效：接收方直接删 L1。</summary>
        public const byte Invalidate = 3;
    }

    /// <summary>pub/sub 定位符：op + 主键 + 版本；不含实体 payload。</summary>
    internal readonly struct CacheMessage
    {
        /// <summary>创建一条消息。</summary>
        public CacheMessage(byte op, string key, long version)
        {
            Op = op;
            Key = key;
            Version = version;
        }

        /// <summary>操作码，见 CacheOps。</summary>
        public byte Op { get; }

        /// <summary>业务主键。</summary>
        public string Key { get; }

        /// <summary>消息对应的版本。</summary>
        public long Version { get; }
    }

    /// <summary>
    /// 紧凑消息编码：[op:1][version:8 little-endian][keyLen:4][keyUtf8]。
    /// 避免分隔符转义问题，且比 MessagePack 更轻；实体 payload 不放消息里，接收方回拉 L2。
    /// </summary>
    internal static class CacheMessageCodec
    {
        /// <summary>固定头长度：op(1) + version(8 小端) + keyLen(4 小端) = 13 字节。</summary>
        private const int HeaderSize = 1 + 8 + 4;

        /// <summary>编码一条 pub/sub 消息。</summary>
        public static byte[] Encode(byte op, string key, long version)
        {
            var keyBytes = Encoding.UTF8.GetBytes(key);
            var buffer = new byte[HeaderSize + keyBytes.Length];
            buffer[0] = op;
            BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(1, 8), version);
            BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(9, 4), keyBytes.Length);
            Buffer.BlockCopy(keyBytes, 0, buffer, HeaderSize, keyBytes.Length);
            return buffer;
        }

        /// <summary>解码；长度/结构非法返回 false，不抛异常（订阅回调必须容错）。</summary>
        public static bool TryDecode(byte[]? buffer, out CacheMessage message)
        {
            message = default;
            if (buffer == null || buffer.Length < HeaderSize)
            {
                return false;
            }

            var keyLength = BinaryPrimitives.ReadInt32LittleEndian(buffer.AsSpan(9, 4));
            if (keyLength < 0 || keyLength > buffer.Length - HeaderSize)
            {
                return false;
            }

            var op = buffer[0];
            var version = BinaryPrimitives.ReadInt64LittleEndian(buffer.AsSpan(1, 8));
            var key = Encoding.UTF8.GetString(buffer, HeaderSize, keyLength);
            message = new CacheMessage(op, key, version);
            return true;
        }
    }
}

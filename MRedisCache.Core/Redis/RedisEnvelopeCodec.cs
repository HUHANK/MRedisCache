using System;
using StackExchange.Redis;

namespace MRedisCache.Redis
{
    /// <summary>
    /// L2 数据 HASH ↔ CacheEnvelope 的解析器。
    /// HASH 固定字段：version（十进制字符串）、payload（MessagePack 字节）、delete（"0"/"1"）。
    /// 字段名按忽略大小写匹配；没有 version 字段视为无效/未缓存。
    /// </summary>
    internal static class RedisEnvelopeCodec
    {
        /// <summary>解析 HASH；空/缺少 version 返回 null。</summary>
        public static CacheEnvelope? Parse(HashEntry[]? entries)
        {
            if (entries == null || entries.Length == 0)
            {
                return null;
            }

            long version = 0;
            var hasVersion = false;
            var delete = false;
            byte[] payload = Array.Empty<byte>();

            foreach (var entry in entries)
            {
                var name = entry.Name.ToString();
                if (string.Equals(name, "version", StringComparison.OrdinalIgnoreCase))
                {
                    hasVersion = long.TryParse(entry.Value.ToString(), out version);
                }
                else if (string.Equals(name, "delete", StringComparison.OrdinalIgnoreCase))
                {
                    delete = entry.Value == "1";
                }
                else if (string.Equals(name, "payload", StringComparison.OrdinalIgnoreCase))
                {
                    payload = (byte[]?)entry.Value ?? Array.Empty<byte>();
                }
            }

            return hasVersion ? new CacheEnvelope(version, delete, payload) : null;
        }
    }
}

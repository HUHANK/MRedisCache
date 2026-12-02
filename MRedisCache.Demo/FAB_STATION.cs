using System;
using MessagePack;
using SqlSugar;

namespace MRedisCache.Demo
{
    /// <summary>
    /// 演示实体：无 VERSION 列，落库走单 Leader 尽力保证。
    /// CacheKey 与 SugarColumn 主键指向同一属性；GetCacheKey 的返回值必须与 DB 主键一致。
    /// </summary>
    [SugarTable("FAB_STATION")]
    [MessagePackObject]
    public sealed class FAB_STATION : ICacheEntity
    {
        /// <summary>业务主键，同时作为 Redis key 与 L1 key。</summary>
        [Key(0)]
        [CacheKey]
        [SugarColumn(IsPrimaryKey = true, Length = 64)]
        public string STATION_ID { get; set; } = string.Empty;

        /// <summary>业务字段。</summary>
        [Key(1)]
        [SugarColumn(Length = 128, IsNullable = true)]
        public string? STATION_NAME { get; set; }

        /// <summary>返回与 DB 主键一致的值。</summary>
        public string GetCacheKey()
        {
            return STATION_ID;
        }
    }
}

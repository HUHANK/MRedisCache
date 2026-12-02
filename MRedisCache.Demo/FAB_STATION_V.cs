using MessagePack;
using SqlSugar;

namespace MRedisCache.Demo
{
    /// <summary>
    /// 演示实体：带 VERSION 列，落库自动启用
    /// UPDATE/DELETE ... WHERE VERSION &lt; @newVer 的乐观并发守卫。
    /// </summary>
    [SugarTable("FAB_STATION_V")]
    [MessagePackObject]
    public sealed class FAB_STATION_V : ICacheEntity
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

        /// <summary>
        /// 可选：实体存在 VERSION 属性时，落库自动启用 VERSION 条件更新/删除。
        /// </summary>
        [Key(2)]
        [CacheVersion]
        [SugarColumn(IsNullable = false)]
        public long VERSION { get; set; }

        /// <summary>返回与 DB 主键一致的值。</summary>
        public string GetCacheKey()
        {
            return STATION_ID;
        }
    }
}

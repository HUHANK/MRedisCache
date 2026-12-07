using MessagePack;
using SqlSugar;

namespace MRedisCache.Demo
{
    /// <summary>
    /// 联合主键示例：FAB_ID + STATION_ID 同时作为 SqlSugar 主键与缓存 key 分量。
    /// 库按 [CacheKey(Order)] 顺序用 CacheKeyCodec 生成可逆的 Redis key。
    /// </summary>
    [SugarTable("FAB_STATION_COMPOSITE")]
    [MessagePackObject]
    public sealed class FAB_STATION_COMPOSITE : ICacheEntity
    {
        /// <summary>联合主键第一列。</summary>
        [Key(0)]
        [CacheKey(Order = 0)]
        [SugarColumn(IsPrimaryKey = true, Length = 64)]
        public string FAB_ID { get; set; } = string.Empty;

        /// <summary>联合主键第二列。</summary>
        [Key(1)]
        [CacheKey(Order = 1)]
        [SugarColumn(IsPrimaryKey = true, Length = 64)]
        public string STATION_ID { get; set; } = string.Empty;

        /// <summary>业务字段。</summary>
        [Key(2)]
        [SugarColumn(Length = 128, IsNullable = true)]
        public string? STATION_NAME { get; set; }

        /// <summary>可选 VERSION：验证联合主键 + 版本守卫同时生效。</summary>
        [Key(3)]
        [CacheVersion]
        [SugarColumn(IsNullable = false)]
        public long VERSION { get; set; }

        /// <summary>返回与库内部一致的联合 key 编码，便于外部日志/排查。</summary>
        public string GetCacheKey()
        {
            return CacheKeyCodec.Build(FAB_ID, STATION_ID);
        }
    }
}

namespace MRedisCache
{
    /// <summary>
    /// 缓存实体必须实现的契约。GetCacheKey 返回业务主键（Redis key 与 L1 key 均使用该值）。
    /// </summary>
    public interface ICacheEntity
    {
        /// <summary>
        /// 返回业务主键（L1 key / Redis data key / dirty ZSET member 共用）。
        /// 必须与 DB 主键属性的值一致，且在业务生命周期内稳定。
        /// </summary>
        string GetCacheKey();
    }
}

namespace MRedisCache
{
    /// <summary>
    /// 缓存实体必须实现的契约。GetCacheKey 返回业务主键（Redis key 与 L1 key 均使用该值）。
    /// </summary>
    public interface ICacheEntity
    {
        /// <summary>
        /// 返回业务主键（L1 key / Redis data key / dirty ZSET member 共用）。
        /// <para>
        /// 单主键：返回该主键值。
        /// 联合主键：返回 <see cref="CacheKeyCodec.Build(object?[])"/> 的结果。
        /// 库内部会按 [CacheKey(Order)] 重新构造同一个 key；
        /// 外部调用 GetAsync/RemoveAsync 时必须传入相同格式的 key。
        /// 主键在业务生命周期内必须稳定，且与 DB 主键值一致。
        /// </para>
        /// </summary>
        string GetCacheKey();
    }
}

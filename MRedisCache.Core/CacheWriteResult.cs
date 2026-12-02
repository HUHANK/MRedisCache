namespace MRedisCache
{
    /// <summary>
    /// 写 API 返回值。默认 MemoryOnly 模式下，Accepted 表示 L1 已写入并已进入 L2 异步刷新队列。
    /// </summary>
    public enum CacheWriteResult
    {
        /// <summary>L1 已写入，L2 刷新已排队。</summary>
        Accepted = 0,

        /// <summary>L1 已写入，但 L2 暂时不可用，稍后重试。</summary>
        AcceptedLocalOnly = 1,

        /// <summary>版本低于当前缓存版本，已被更高版本覆盖。</summary>
        Superseded = 2,

        /// <summary>过载或参数不合法，未写入。</summary>
        Rejected = 3,

        /// <summary>客户端正在关闭。</summary>
        ShuttingDown = 4
    }
}

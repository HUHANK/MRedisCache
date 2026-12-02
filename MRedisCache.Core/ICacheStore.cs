using System.Threading;
using System.Threading.Tasks;

namespace MRedisCache
{
    /// <summary>单实体缓存读写接口。</summary>
    /// <summary>单实体缓存读写接口。</summary>
    public interface ICacheStore<T> where T : class, ICacheEntity
    {
        /// <summary>读取：L1 → L2 → L3，未找到返回 null。</summary>
        Task<T?> GetAsync(string id, CancellationToken cancellationToken = default);

        /// <summary>整实体 upsert；默认只写 L1 即返回，后台刷 L2。</summary>
        Task<CacheWriteResult> SetAsync(T entity, CancellationToken cancellationToken = default);

        /// <summary>删除；写 tombstone 并异步刷 L2/落库。</summary>
        Task<CacheWriteResult> RemoveAsync(string id, CancellationToken cancellationToken = default);
    }
}

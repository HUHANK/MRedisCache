using System;
using System.Threading;
using System.Threading.Tasks;
using StackExchange.Redis;

namespace MRedisCache.Internal
{
    /// <summary>
    /// 非泛型实体表视图：供写泵、pub/sub、Leader 落库等基础设施按统一方式访问。
    /// </summary>
    internal interface ICacheTable : IDisposable
    {
        /// <summary>Redis 实体名（默认 SugarTable 表名）。</summary>
        string EntityName { get; }

        /// <summary>实体 CLR 类型。</summary>
        Type EntityType { get; }

        /// <summary>实体级 hash tag（含 {}），同一实体的所有 key/channel 共用。</summary>
        string Tag { get; }

        /// <summary>数据 HASH key。</summary>
        RedisKey DataKey(string id);

        /// <summary>脏 key ZSET key。</summary>
        RedisKey DirtyKey { get; }

        /// <summary>死信 ZSET key。</summary>
        RedisKey DeadKey { get; }

        /// <summary>sharded pub/sub channel。</summary>
        string Channel { get; }

        /// <summary>写泵成功回调：清除 L1 pending。</summary>
        void OnL2WriteCompleted(string id, long version);

        /// <summary>写泵版本被拒回调：清 pending 并强制回拉 L2。</summary>
        void OnL2WriteRejected(string id, long version);

        /// <summary>远端 pub/sub 消息回调。</summary>
        void OnRemoteMessage(byte op, string id, long version);

        /// <summary>强制从 L2 回拉单个 key。</summary>
        Task RefreshAsync(string id, CancellationToken cancellationToken);

        /// <summary>Leader 单轮落库（从 L2 读最新值写 DB）。</summary>
        Task FlushDirtyAsync(CancellationToken cancellationToken);

        /// <summary>L1 淘汰扫描。</summary>
        void EvictL1();
    }
}

using System;

namespace MRedisCache.Internal
{
    /// <summary>
    /// Redis key 命名。同一实体的所有 key 使用同一个 hash tag，保证 Cluster 下脚本只落一个 slot。
    /// 示例（KeyPrefix=cache, CacheName=demo, 实体=FAB_STATION）：
    ///   {cache:demo:FAB_STATION}:data:ST01  数据 HASH（version/payload/delete）
    ///   {cache:demo:FAB_STATION}:dirty      脏 key ZSET（member=主键）
    ///   {cache:demo:FAB_STATION}:dead       死信 ZSET（member=主键@版本）
    ///   {cache:demo:FAB_STATION}:ch         sharded pub/sub channel
    ///   cache:demo:entities                 实体名注册 SET
    ///   cache:demo:leader:lock              Leader 锁
    ///   cache:demo:worker:id                workerId INCR
    /// </summary>
    internal sealed class KeySpace
    {
        /// <summary>构造命名空间；prefix/cacheName 的合法性由 MRedisCacheOptions.Validate 保证。</summary>
        public KeySpace(string prefix, string cacheName)
        {
            Namespace = prefix + ":" + cacheName;
        }

        /// <summary>命名空间：KeyPrefix:CacheName。</summary>
        public string Namespace { get; }

        /// <summary>实体名注册 SET，便于运维查看当前缓存了哪些实体。</summary>
        public string EntitiesKey => Namespace + ":entities";

        /// <summary>全局 Leader 锁 key（单独访问，不需要 hash tag）。</summary>
        public string LeaderLockKey => Namespace + ":leader:lock";

        /// <summary>workerId 分配 key（Redis INCR 兜底）。</summary>
        public string WorkerIdKey => Namespace + ":worker:id";

        /// <summary>生成实体级 hash tag（含花括号），同一实体的 data/dirty/dead/channel 共用。</summary>
        public string GetTag(string entityName)
        {
            if (string.IsNullOrWhiteSpace(entityName))
            {
                throw new ArgumentException("Entity name cannot be empty.", nameof(entityName));
            }

            if (entityName.IndexOf('{') >= 0 || entityName.IndexOf('}') >= 0)
            {
                throw new ArgumentException("Entity name cannot contain '{' or '}': " + entityName, nameof(entityName));
            }

            return "{" + Namespace + ":" + entityName + "}";
        }

        /// <summary>实体数据 HASH：{tag}:data:{id}。</summary>
        public static string DataKey(string tag, string id)
        {
            return tag + ":data:" + id;
        }

        /// <summary>脏 key ZSET：{tag}:dirty，member=主键，score=入脏/下次处理时间(ms)。</summary>
        public static string DirtyKey(string tag)
        {
            return tag + ":dirty";
        }

        /// <summary>死信 ZSET：{tag}:dead，member=主键@版本。</summary>
        public static string DeadKey(string tag)
        {
            return tag + ":dead";
        }

        /// <summary>实体 sharded pub/sub channel：{tag}:ch，与数据 key 同 slot。</summary>
        public static string Channel(string tag)
        {
            return tag + ":ch";
        }
    }
}

using StackExchange.Redis;

namespace MRedisCache.Redis
{
    /// <summary>
    /// 所有 Lua 均为单实体 slot 内操作：data/version/delete 在同一个 HASH，dirty 与 channel 同 hash tag。
    /// 版本比较按十进制字符串做，避免 Lua double 精度丢失。
    /// </summary>
    internal static class LuaScripts
    {
        /// <summary>
        /// 版本比较函数：按十进制字符串长度 + 字典序比较。
        /// Redis Lua 5.1 的 number 是 double，只有 53bit 精确整数范围；雪花版本是 63bit，
        /// 用 tonumber 比较会在低位产生精度丢失，因此这里不能转数字。
        /// 入参为无符号十进制字符串；a 严格大于 b 返回 true，相等返回 false。
        /// </summary>
        private const string VersionCompare = @"
local function ver_gt(a, b)
    if not b then return true end
    if not a then return false end
    a = string.gsub(a, '^0+', '')
    b = string.gsub(b, '^0+', '')
    if a == '' then a = '0' end
    if b == '' then b = '0' end
    local la = string.len(a)
    local lb = string.len(b)
    if la ~= lb then return la > lb end
    return a > b
end
";

        /// <summary>
        /// 写入/删除主脚本（所有 key 同 hash tag、同 slot）。
        /// KEYS：
        ///   @dataKey  HASH，字段 version / payload / delete；
        ///   @dirtyKey ZSET，member=业务主键，score=入脏或下次处理时间(ms)。
        /// ARGV：
        ///   @version 新版本（十进制字符串）；@payload MessagePack 字节；@deleteFlag "0"/"1"；
        ///   @dirtyScore 入脏时间戳(ms)；@member 业务主键；@channel sharded channel；@message 广播定位符。
        /// 返回：1=写入成功；0=已有更高版本，拒绝覆盖（调用方需回拉 L2 修正 L1）。
        /// 原子保证：版本比较、HSET、PERSIST、ZADD dirty、SPUBLISH 在同一脚本内完成，
        /// 避免“值写了但脏标记/广播丢了”的中间态。
        /// </summary>
        public static readonly LuaScript SetIfNewer = LuaScript.Prepare(
            VersionCompare + @"
-- 当前版本不存在时允许写入；存在时必须严格更大。
local cur = redis.call('HGET', @dataKey, 'version')
if cur and not ver_gt(@version, cur) then
    return 0
end
-- 三字段放在同一个 HASH，Lua 可直接比较 version，无需解析 payload。
redis.call('HSET', @dataKey, 'version', @version, 'payload', @payload, 'delete', @deleteFlag)
-- 写后清除可能的 TTL，保证脏数据不会先过期。
redis.call('PERSIST', @dataKey)
-- 入脏时间作为 score；落库成功后按 score 校验再 ZREM。
redis.call('ZADD', @dirtyKey, @dirtyScore, @member)
-- 只广播定位符（op/key/version），不带 payload；同 hash tag 保证同 slot。
redis.call('SPUBLISH', @channel, @message)
return 1
");

        /// <summary>
        /// 读穿透回填脚本（只操作 @dataKey）。
        /// 只写 HASH，不 ZADD dirty、不 SPUBLISH：数据本来就在 DB，回填不应触发再落库/广播。
        /// 回填版本必须取 DB 的 VERSION（没有 VERSION 列时取 0），不能新生成雪花，
        /// 否则会压掉尚未刷到 L2 的 pending 写。
        /// 返回：1=写入；0=已有更高版本。
        /// </summary>
        public static readonly LuaScript Backfill = LuaScript.Prepare(
            VersionCompare + @"
-- 只在版本严格更大时覆盖；版本 0 表示“来自 DB、最低优先级”。
local cur = redis.call('HGET', @dataKey, 'version')
if cur and not ver_gt(@version, cur) then
    return 0
end
redis.call('HSET', @dataKey, 'version', @version, 'payload', @payload, 'delete', @deleteFlag)
redis.call('PERSIST', @dataKey)
return 1
");

        /// <summary>
        /// 落库成功后移除 dirty 标记。
        /// 只有当前 score 与处理时读取的 score 完全一致才 ZREM：
        /// 处理期间同一 key 若被新写，score 会被新写入更新，此时保留 dirty，下一轮继续落最新值。
        /// 返回：1=已移除或本来不存在；0=score 已变，保留。
        /// </summary>
        public static readonly LuaScript ZRemIfScoreUnchanged = LuaScript.Prepare(@"
-- ZSCORE 返回字符串；score 是毫秒时间戳，未超过 2^53，tonumber 安全。
local cur = redis.call('ZSCORE', @dirtyKey, @member)
if not cur then
    return 1
end
if tonumber(cur) == tonumber(@expectedScore) then
    redis.call('ZREM', @dirtyKey, @member)
    return 1
end
return 0
");

        /// <summary>
        /// Leader 续约：仅当锁值仍是自己的 instanceId 时才 PEXPIRE。
        /// 防止进程暂停超过 TTL、锁已被新 Leader 获取后，旧进程醒来误续约。
        /// </summary>
        public static readonly LuaScript LeaderRenew = LuaScript.Prepare(@"
if redis.call('GET', @lockKey) == @instanceId then
    return redis.call('PEXPIRE', @lockKey, @ttlMs)
end
return 0
");

        /// <summary>释放 Leader 锁：仅当锁值仍是自己的 instanceId 时才 DEL。</summary>
        public static readonly LuaScript LeaderRelease = LuaScript.Prepare(@"
if redis.call('GET', @lockKey) == @instanceId then
    return redis.call('DEL', @lockKey)
end
return 0
");
    }
}

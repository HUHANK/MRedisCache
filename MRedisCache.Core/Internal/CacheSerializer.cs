using System;
using MessagePack;
using MessagePack.Resolvers;

namespace MRedisCache.Internal
{
    /// <summary>
    /// MessagePack 序列化入口。
    /// 使用 ContractlessStandardResolver 兼容 [MessagePackObject] 和普通 POCO；
    /// UntrustedData 模式限制反序列化深度/大小，防止异常载荷拖垮进程。
    /// </summary>
    internal static class CacheSerializer
    {
        /// <summary>
        /// 全局复用的序列化配置：Contractless 兼容带/不带 MessagePack 特性的实体，
        /// UntrustedData 限制深度与大小。MessagePackSerializerOptions 线程安全，构造后不再修改。
        /// </summary>
        private static readonly MessagePackSerializerOptions Options =
            MessagePackSerializerOptions.Standard
                .WithResolver(ContractlessStandardResolver.Instance)
                .WithSecurity(MessagePackSecurity.UntrustedData);

        /// <summary>泛型序列化（编译期已知实体类型）。</summary>
        public static byte[] Serialize<T>(T value)
        {
            return MessagePackSerializer.Serialize(value, Options);
        }

        /// <summary>泛型反序列化。</summary>
        public static T Deserialize<T>(byte[] payload)
        {
            return MessagePackSerializer.Deserialize<T>(payload, Options)!;
        }

        /// <summary>运行时类型序列化（落库层按 Type 处理时使用）。</summary>
        public static byte[] Serialize(Type type, object value)
        {
            return MessagePackSerializer.Serialize(type, value, Options);
        }

        /// <summary>运行时类型反序列化。</summary>
        public static object Deserialize(Type type, byte[] payload)
        {
            return MessagePackSerializer.Deserialize(type, payload, Options)!;
        }
    }
}

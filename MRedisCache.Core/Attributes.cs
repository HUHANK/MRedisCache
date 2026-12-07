using System;

namespace MRedisCache
{
    /// <summary>
    /// 标记业务主键属性。未标记时退化为 SugarColumn(IsPrimaryKey=true) 或名为 ID 的属性。
    /// <para>
    /// 联合主键：在多个主键属性上分别标记 [CacheKey]，用 Order 指定组成顺序；
    /// 每个联合主键属性还应同时标记 [SugarColumn(IsPrimaryKey=true)]，
    /// 且属性集合必须与 SqlSugar 的主键集合一致。
    /// 库会用 CacheKeyCodec 生成可逆、无分隔符冲突的 Redis key。
    /// </para>
    /// </summary>
    [AttributeUsage(AttributeTargets.Property, AllowMultiple = false, Inherited = true)]
    public sealed class CacheKeyAttribute : Attribute
    {
        /// <summary>
        /// 联合主键中的顺序（从 0 开始）。多个 [CacheKey] 按 Order 排序，
        /// Order 相同或未设置时按属性声明顺序（MetadataToken）排序。
        /// </summary>
        public int Order { get; set; }
    }

    /// <summary>
    /// 标记 DB 版本列属性（long）。实体有此属性时，落库启用 VERSION 条件更新/删除。
    /// </summary>
    [AttributeUsage(AttributeTargets.Property, AllowMultiple = false, Inherited = true)]
    public sealed class CacheVersionAttribute : Attribute
    {
    }

    /// <summary>
    /// 覆盖 Redis 实体名（默认取 SugarTable 表名，其次类型名）。DB 表名仍由 SqlSugar 决定。
    /// </summary>
    [AttributeUsage(AttributeTargets.Class, AllowMultiple = false, Inherited = false)]
    public sealed class CacheTableAttribute : Attribute
    {
        /// <summary>指定 Redis 实体名；不能为空，不能含 {}。</summary>
        public CacheTableAttribute(string name)
        {
            if (string.IsNullOrWhiteSpace(name))
            {
                throw new ArgumentException("Cache table name cannot be empty.", nameof(name));
            }

            Name = name;
        }

        /// <summary>Redis 实体名，参与 hash tag 与 channel 命名。</summary>
        public string Name { get; }
    }
}

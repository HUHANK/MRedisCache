using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Linq.Expressions;
using System.Reflection;
using SqlSugar;

namespace MRedisCache.Internal
{
    /// <summary>
    /// 实体元数据：表名、主键属性、可选 VERSION 属性，以及编译后的取值/赋值委托。
    /// 反射只在类型首次使用时执行一次，后续读路径无反射开销。
    /// </summary>
    internal abstract class EntityMeta
    {
        /// <summary>按类型缓存元数据；GetOrAdd 保证同一类型只解析一次。</summary>
        private static readonly ConcurrentDictionary<Type, EntityMeta> Cache =
            new ConcurrentDictionary<Type, EntityMeta>();

        protected EntityMeta(Type entityType)
        {
            EntityType = entityType;
        }

        /// <summary>实体 CLR 类型。</summary>
        public Type EntityType { get; }

        /// <summary>Redis 实体名（默认 SugarTable 表名，其次类型名）。</summary>
        public abstract string EntityName { get; }

        /// <summary>
        /// 主键属性集合。单主键 Count=1；联合主键按 [CacheKey.Order] 再按声明顺序排列。
        /// </summary>
        public abstract IReadOnlyList<PropertyInfo> KeyProperties { get; }

        /// <summary>是否为联合主键。</summary>
        public abstract bool IsCompositeKey { get; }

        /// <summary>可选的 VERSION 属性；存在时启用 DB 条件更新/删除。</summary>
        public abstract PropertyInfo? VersionProperty { get; }

        /// <summary>是否启用 VERSION 守卫。</summary>
        public abstract bool HasVersion { get; }

        /// <summary>
        /// 取缓存 key：单主键沿用实体 GetCacheKey()；
        /// 联合主键由 KeyProperties 顺序 + CacheKeyCodec 生成可逆字符串。
        /// </summary>
        public abstract string GetKey(object entity);

        /// <summary>按 KeyProperties 顺序读取实体主键值。</summary>
        public abstract object[] GetKeyValues(object entity);

        /// <summary>按 KeyProperties 顺序把主键值编码为缓存 key。</summary>
        public abstract string BuildKeyFromValues(IReadOnlyList<object> values);

        /// <summary>
        /// 把缓存 key 反解为 DB 主键值。
        /// 单主键按属性类型转换；联合主键按 CacheKeyCodec 解析并逐列转换。
        /// </summary>
        public abstract object[] ParseKey(string key);

        /// <summary>读取实体版本；无 VERSION 属性返回 0。</summary>
        public abstract long GetVersion(object entity);

        /// <summary>写入实体版本；无 VERSION 属性时无操作。</summary>
        public abstract void SetVersion(object entity, long version);

        /// <summary>MessagePack 序列化实体。</summary>
        public abstract byte[] Serialize(object entity);

        /// <summary>MessagePack 反序列化实体。</summary>
        public abstract object Deserialize(byte[] payload);

        /// <summary>获取泛型元数据实例。</summary>
        public static EntityMeta<T> Get<T>() where T : class, ICacheEntity
        {
            return (EntityMeta<T>)Get(typeof(T));
        }

        /// <summary>
        /// 获取（或创建）元数据。要求类型实现 ICacheEntity；
        /// 主键/版本解析失败会在这里 fail-fast，避免运行到 DB 阶段才报错。
        /// </summary>
        public static EntityMeta Get(Type type)
        {
            if (type == null)
            {
                throw new ArgumentNullException(nameof(type));
            }

            if (!typeof(ICacheEntity).IsAssignableFrom(type))
            {
                throw new InvalidOperationException(
                    "Type " + type.FullName + " must implement " + typeof(ICacheEntity).FullName + ".");
            }

            return Cache.GetOrAdd(type, static t =>
            {
                var metaType = typeof(EntityMeta<>).MakeGenericType(t);
                return (EntityMeta)Activator.CreateInstance(metaType, nonPublic: true)!;
            });
        }
    }

    /// <summary>
    /// 单个实体类型的元数据实例。构造后不可变，可被多线程并发使用；
    /// 反射与表达式编译只在首次 Get&lt;T&gt;() 时执行一次。
    /// </summary>
    internal sealed class EntityMeta<T> : EntityMeta where T : class, ICacheEntity
    {
        /// <summary>
        /// 编译后的 VERSION 读取委托；实体无 VERSION 属性时为 null。
        /// 构造后不变，线程安全；避免每次读写版本都走 PropertyInfo 反射。
        /// </summary>
        private readonly Func<T, long>? _versionGetter;

        /// <summary>编译后的 VERSION 写入委托；实体无 VERSION 属性时为 null。</summary>
        private readonly Action<T, long>? _versionSetter;

        /// <summary>
        /// 按 KeyProperties 顺序编译的主键取值委托（装箱为 object）。
        /// 用于 Set 时生成联合 key、落库时取主键值；数组构造后不再修改。
        /// </summary>
        private readonly Func<T, object>[] _keyGetters;

        /// <summary>
        /// 按 KeyProperties 顺序编译的主键分量解析委托（string → 属性类型）。
        /// 用于 Get/Remove 的 key 反解；数组构造后不再修改。
        /// </summary>
        private readonly Func<string, object>[] _keyParsers;

        private EntityMeta()
            : base(typeof(T))
        {
            EntityName = ResolveEntityName();
            KeyProperties = ResolveKeyProperties();
            VersionProperty = ResolveVersionProperty();
            _keyGetters = BuildKeyGetters();
            _keyParsers = KeyProperties
                .Select(property => BuildKeyParser(property.PropertyType))
                .ToArray();

            // 编译成委托，避免每次读写版本都走 PropertyInfo 反射。
            if (VersionProperty != null)
            {
                var instance = Expression.Parameter(typeof(T), "x");
                var property = Expression.Property(instance, VersionProperty);
                _versionGetter = Expression.Lambda<Func<T, long>>(property, instance).Compile();

                var value = Expression.Parameter(typeof(long), "v");
                var assign = Expression.Assign(property, value);
                _versionSetter = Expression.Lambda<Action<T, long>>(assign, instance, value).Compile();
            }
        }

        public override string EntityName { get; }

        public override IReadOnlyList<PropertyInfo> KeyProperties { get; }

        public override bool IsCompositeKey => KeyProperties.Count > 1;

        public override PropertyInfo? VersionProperty { get; }

        public override bool HasVersion => VersionProperty != null;

        public override string GetKey(object entity)
        {
            if (IsCompositeKey)
            {
                return BuildKeyFromValues(GetKeyValues(entity));
            }

            // 单主键保持旧行为：以实体 GetCacheKey() 为准，避免改变已有 Redis key。
            return ((ICacheEntity)entity).GetCacheKey();
        }

        public override object[] GetKeyValues(object entity)
        {
            var typed = (T)entity;
            var values = new object[KeyProperties.Count];

            for (var i = 0; i < values.Length; i++)
            {
                values[i] = _keyGetters[i](typed);
                if (values[i] == null)
                {
                    throw new InvalidOperationException(
                        "Primary key property cannot be null: " +
                        typeof(T).FullName + "." + KeyProperties[i].Name);
                }
            }

            return values;
        }

        public override string BuildKeyFromValues(IReadOnlyList<object> values)
        {
            if (values.Count != KeyProperties.Count)
            {
                throw new ArgumentException(
                    "Expected " + KeyProperties.Count + " key values but got " + values.Count + ".",
                    nameof(values));
            }

            if (!IsCompositeKey)
            {
                return CacheKeyCodec.FormatComponent(values[0]);
            }

            // 与 CacheKeyCodec.Build 保持完全一致的格式：长度:值|，长度是字符串长度。
            var builder = new System.Text.StringBuilder();
            for (var i = 0; i < values.Count; i++)
            {
                var text = CacheKeyCodec.FormatComponent(values[i]);
                builder.Append(text.Length).Append(':').Append(text).Append('|');
            }

            return builder.ToString();
        }

        public override object[] ParseKey(string key)
        {
            if (!IsCompositeKey)
            {
                return new[] { _keyParsers[0](key) };
            }

            var parts = CacheKeyCodec.Parse(key);
            if (parts.Count != KeyProperties.Count)
            {
                throw new FormatException(
                    "Composite cache key for " + typeof(T).FullName + " expected " +
                    KeyProperties.Count + " components but got " + parts.Count + ": " + key);
            }

            var values = new object[parts.Count];
            for (var i = 0; i < values.Length; i++)
            {
                values[i] = _keyParsers[i](parts[i]);
            }

            return values;
        }

        public override long GetVersion(object entity)
        {
            return _versionGetter == null ? 0 : _versionGetter((T)entity);
        }

        public override void SetVersion(object entity, long version)
        {
            _versionSetter?.Invoke((T)entity, version);
        }

        public override byte[] Serialize(object entity)
        {
            return CacheSerializer.Serialize((T)entity);
        }

        public override object Deserialize(byte[] payload)
        {
            return CacheSerializer.Deserialize<T>(payload);
        }

        /// <summary>
        /// Redis 实体名：CacheTable 特性 &gt; SugarTable 表名 &gt; 类型名。
        /// 名称中不能含 {}，否则会破坏 Redis hash tag。
        /// </summary>
        private static string ResolveEntityName()
        {
            var cacheTable = typeof(T).GetCustomAttribute<CacheTableAttribute>(true);
            if (cacheTable != null)
            {
                return ValidateEntityName(cacheTable.Name);
            }

            var sugarTable = typeof(T).GetCustomAttribute<SugarTable>(true);
            if (sugarTable != null && !string.IsNullOrWhiteSpace(sugarTable.TableName))
            {
                return ValidateEntityName(sugarTable.TableName);
            }

            return ValidateEntityName(typeof(T).Name);
        }

        private static string ValidateEntityName(string name)
        {
            if (string.IsNullOrWhiteSpace(name))
            {
                throw new InvalidOperationException("Cache entity name cannot be empty for " + typeof(T).FullName + ".");
            }

            if (name.IndexOf('{') >= 0 || name.IndexOf('}') >= 0)
            {
                throw new InvalidOperationException("Cache entity name cannot contain '{' or '}': " + name);
            }

            return name;
        }

        /// <summary>
        /// 解析主键属性集合：
        /// - 多个 [CacheKey]：联合主键，按 Order 再按声明顺序排序；要求这些属性也是 SqlSugar 主键；
        /// - 单个 [CacheKey]：单主键；若 SqlSugar 还有其它主键则报错，提示补全联合标记；
        /// - 无 [CacheKey]：使用所有 SugarColumn(IsPrimaryKey=true)，多个即联合主键；
        /// - 都没有：回退到名为 ID 的属性。
        /// 联合主键的 Redis key 由 CacheKeyCodec 生成可逆字符串。
        /// </summary>
        private static IReadOnlyList<PropertyInfo> ResolveKeyProperties()
        {
            var properties = typeof(T).GetProperties(BindingFlags.Public | BindingFlags.Instance);

            var cacheKeyProperties = properties
                .Where(p => p.GetCustomAttribute<CacheKeyAttribute>(true) != null)
                .ToList();

            var sugarPrimaryKeys = properties
                .Where(p =>
                {
                    var column = p.GetCustomAttribute<SugarColumn>(true);
                    return column != null && column.IsPrimaryKey;
                })
                .ToList();

            if (cacheKeyProperties.Count > 0)
            {
                if (cacheKeyProperties.Count == 1)
                {
                    if (sugarPrimaryKeys.Count > 1)
                    {
                        throw new InvalidOperationException(
                            "Entity " + typeof(T).FullName +
                            " has multiple SqlSugar primary keys but only one [CacheKey]. " +
                            "Mark every composite key property with [CacheKey(Order = ...)].");
                    }

                    if (sugarPrimaryKeys.Count == 1 && sugarPrimaryKeys[0] != cacheKeyProperties[0])
                    {
                        throw new InvalidOperationException(
                            "The [CacheKey] property and the [SugarColumn(IsPrimaryKey=true)] property " +
                            "must be the same for " + typeof(T).FullName + ".");
                    }

                    ValidateReadable(cacheKeyProperties);
                    return cacheKeyProperties;
                }

                // 联合主键：CacheKey 与 SqlSugar 主键集合必须完全一致，顺序由 CacheKey.Order 决定。
                if (sugarPrimaryKeys.Count != cacheKeyProperties.Count
                    || cacheKeyProperties.Any(cp => !sugarPrimaryKeys.Contains(cp)))
                {
                    throw new InvalidOperationException(
                        "For composite key entity " + typeof(T).FullName +
                        ", every [CacheKey] property must also be [SugarColumn(IsPrimaryKey=true)], " +
                        "and the two property sets must match exactly.");
                }

                var ordered = cacheKeyProperties
                    .OrderBy(p => p.GetCustomAttribute<CacheKeyAttribute>(true)!.Order)
                    .ThenBy(p => p.MetadataToken)
                    .ToList();

                ValidateReadable(ordered);
                return ordered;
            }

            if (sugarPrimaryKeys.Count > 0)
            {
                var ordered = sugarPrimaryKeys
                    .OrderBy(p => p.MetadataToken)
                    .ToList();

                ValidateReadable(ordered);
                return ordered;
            }

            var idProperty = properties.FirstOrDefault(
                p => string.Equals(p.Name, "ID", StringComparison.OrdinalIgnoreCase));

            if (idProperty == null)
            {
                throw new InvalidOperationException(
                    "Cannot resolve primary key property for " + typeof(T).FullName +
                    ". Add [CacheKey], multiple [CacheKey(Order=...)] for a composite key, " +
                    "or [SugarColumn(IsPrimaryKey = true)].");
            }

            ValidateReadable(new[] { idProperty });
            return new[] { idProperty };
        }

        private static void ValidateReadable(IEnumerable<PropertyInfo> properties)
        {
            foreach (var property in properties)
            {
                if (!property.CanRead)
                {
                    throw new InvalidOperationException(
                        "Primary key property must be readable: " + property.Name);
                }
            }
        }

        private Func<T, object>[] BuildKeyGetters()
        {
            var instance = Expression.Parameter(typeof(T), "x");

            return KeyProperties.Select(property =>
            {
                var body = Expression.Convert(
                    Expression.Property(instance, property),
                    typeof(object));
                return Expression.Lambda<Func<T, object>>(body, instance).Compile();
            }).ToArray();
        }

        /// <summary>
        /// 把 Redis key 的分量字符串转换回主键属性类型。
        /// 复合主键分量由 CacheKeyCodec 按固定格式生成，这里必须使用可往返的解析。
        /// </summary>
        private static Func<string, object> BuildKeyParser(Type keyType)
        {
            if (keyType == typeof(string))
            {
                return static value => value;
            }

            if (keyType == typeof(Guid))
            {
                return static value => Guid.Parse(value);
            }

            if (keyType == typeof(DateTime))
            {
                return static value => DateTime.Parse(
                    value,
                    CultureInfo.InvariantCulture,
                    DateTimeStyles.RoundtripKind);
            }

            if (keyType == typeof(DateTimeOffset))
            {
                return static value => DateTimeOffset.Parse(
                    value,
                    CultureInfo.InvariantCulture,
                    DateTimeStyles.RoundtripKind);
            }

            if (keyType == typeof(bool))
            {
                return static value => value == "1" ? true : value == "0" ? false : bool.Parse(value);
            }

            if (keyType.IsEnum)
            {
                return value => Enum.Parse(keyType, value, ignoreCase: true);
            }

            return value => Convert.ChangeType(value, keyType, CultureInfo.InvariantCulture)!;
        }

        /// <summary>
        /// 可选 VERSION 属性：CacheVersion 特性 &gt; 名称等于 VERSION（忽略大小写）。
        /// 类型必须是 long 且可读写；不存在则不启用 DB 版本守卫。
        /// </summary>
        private static PropertyInfo? ResolveVersionProperty()
        {
            var properties = typeof(T).GetProperties(BindingFlags.Public | BindingFlags.Instance);
            var property = properties.FirstOrDefault(
                p => p.GetCustomAttribute<CacheVersionAttribute>(true) != null);

            if (property == null)
            {
                property = properties.FirstOrDefault(
                    p => string.Equals(p.Name, "VERSION", StringComparison.OrdinalIgnoreCase));
            }

            if (property == null)
            {
                return null;
            }

            if (property.PropertyType != typeof(long))
            {
                throw new InvalidOperationException(
                    "Version property must be long: " + typeof(T).FullName + "." + property.Name);
            }

            if (!property.CanRead || !property.CanWrite)
            {
                throw new InvalidOperationException(
                    "Version property must be readable and writable: " + property.Name);
            }

            return property;
        }

    }
}

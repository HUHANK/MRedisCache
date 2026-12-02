using System;
using System.Collections.Concurrent;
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

        /// <summary>主键属性（用于 DB 条件表达式）。</summary>
        public abstract PropertyInfo KeyProperty { get; }

        /// <summary>可选的 VERSION 属性；存在时启用 DB 条件更新/删除。</summary>
        public abstract PropertyInfo? VersionProperty { get; }

        /// <summary>是否启用 VERSION 守卫。</summary>
        public abstract bool HasVersion { get; }

        /// <summary>取缓存 key（直接调用实体 ICacheEntity.GetCacheKey）。</summary>
        public abstract string GetKey(object entity);

        /// <summary>把缓存 key 字符串转换为 DB 主键属性类型。</summary>
        public abstract object ConvertKey(string key);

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

    internal sealed class EntityMeta<T> : EntityMeta where T : class, ICacheEntity
    {
        private readonly Func<T, long>? _versionGetter;
        private readonly Action<T, long>? _versionSetter;
        private readonly Func<string, object> _keyConverter;

        private EntityMeta()
            : base(typeof(T))
        {
            EntityName = ResolveEntityName();
            KeyProperty = ResolveKeyProperty();
            VersionProperty = ResolveVersionProperty();
            _keyConverter = BuildKeyConverter(KeyProperty.PropertyType);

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

        public override PropertyInfo KeyProperty { get; }

        public override PropertyInfo? VersionProperty { get; }

        public override bool HasVersion => VersionProperty != null;

        public override string GetKey(object entity)
        {
            return ((ICacheEntity)entity).GetCacheKey();
        }

        public override object ConvertKey(string key)
        {
            return _keyConverter(key);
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
        /// 主键解析顺序：CacheKey 特性 &gt; SugarColumn(IsPrimaryKey=true) &gt; 名为 ID 的属性。
        /// 都找不到时 fail-fast，提示业务实体补特性。
        /// </summary>
        private static PropertyInfo ResolveKeyProperty()
        {
            var properties = typeof(T).GetProperties(BindingFlags.Public | BindingFlags.Instance);

            var property = properties.FirstOrDefault(
                p => p.GetCustomAttribute<CacheKeyAttribute>(true) != null);

            if (property == null)
            {
                property = properties.FirstOrDefault(p =>
                {
                    var column = p.GetCustomAttribute<SugarColumn>(true);
                    return column != null && column.IsPrimaryKey;
                });
            }

            if (property == null)
            {
                property = properties.FirstOrDefault(
                    p => string.Equals(p.Name, "ID", StringComparison.OrdinalIgnoreCase));
            }

            if (property == null)
            {
                throw new InvalidOperationException(
                    "Cannot resolve primary key property for " + typeof(T).FullName +
                    ". Add [CacheKey] or [SugarColumn(IsPrimaryKey = true)].");
            }

            if (!property.CanRead)
            {
                throw new InvalidOperationException("Primary key property must be readable: " + property.Name);
            }

            return property;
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

        /// <summary>把 Redis key 字符串转换成 DB 主键类型；支持 string/Guid/枚举/常见数值类型。</summary>
        private static Func<string, object> BuildKeyConverter(Type keyType)
        {
            if (keyType == typeof(string))
            {
                return static key => key;
            }

            if (keyType == typeof(Guid))
            {
                return static key => Guid.Parse(key);
            }

            if (keyType.IsEnum)
            {
                return key => Enum.Parse(keyType, key, ignoreCase: true);
            }

            return key => Convert.ChangeType(key, keyType, CultureInfo.InvariantCulture)!;
        }
    }
}

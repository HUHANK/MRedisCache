using System;
using System.Collections;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Linq.Expressions;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using MRedisCache.Internal;
using SqlSugar;

namespace MRedisCache.Persistence
{
    /// <summary>
    /// 运行时构造 SqlSugar 可翻译的表达式（泛型 T 在编译期不知道具体属性，只能反射 + 表达式树）。
    /// 列名来自实体特性，参数值始终以常量/参数传入，不存在 SQL 注入。
    /// </summary>
    internal static class DbExpression
    {
        /// <summary>构造 x =&gt; x.Pk == value。</summary>
        public static Expression<Func<T, bool>> BuildEquals<T>(PropertyInfo property, object value)
        {
            var parameter = Expression.Parameter(typeof(T), "x");
            var body = Expression.Equal(
                Expression.Property(parameter, property),
                Expression.Constant(value, property.PropertyType));
            return Expression.Lambda<Func<T, bool>>(body, parameter);
        }

        /// <summary>
        /// 构造联合主键条件：x =&gt; x.Pk1 == v1 &amp;&amp; x.Pk2 == v2 &amp;&amp; ...
        /// 单主键时退化为 BuildEquals。
        /// </summary>
        public static Expression<Func<T, bool>> BuildKeyEquals<T>(
            IReadOnlyList<PropertyInfo> properties,
            IReadOnlyList<object> values)
        {
            if (properties == null)
            {
                throw new ArgumentNullException(nameof(properties));
            }

            if (values == null)
            {
                throw new ArgumentNullException(nameof(values));
            }

            if (properties.Count == 0 || properties.Count != values.Count)
            {
                throw new ArgumentException("Primary key properties and values count mismatch.");
            }

            if (properties.Count == 1)
            {
                return BuildEquals<T>(properties[0], values[0]);
            }

            var parameter = Expression.Parameter(typeof(T), "x");
            Expression? body = null;

            for (var i = 0; i < properties.Count; i++)
            {
                var property = properties[i];
                var value = values[i]
                            ?? throw new InvalidOperationException(
                                "Primary key value is null for " + typeof(T).FullName + "." + property.Name);

                if (!property.PropertyType.IsInstanceOfType(value))
                {
                    value = Convert.ChangeType(value, property.PropertyType, CultureInfo.InvariantCulture)!;
                }

                var equal = Expression.Equal(
                    Expression.Property(parameter, property),
                    Expression.Constant(value, property.PropertyType));

                body = body == null ? equal : Expression.AndAlso(body, equal);
            }

            return Expression.Lambda<Func<T, bool>>(body!, parameter);
        }

        /// <summary>构造 x =&gt; x.VERSION &lt; value，用于乐观并发守卫。</summary>
        public static Expression<Func<T, bool>> BuildLessThan<T>(PropertyInfo property, long value)
        {
            var parameter = Expression.Parameter(typeof(T), "x");
            var body = Expression.LessThan(
                Expression.Property(parameter, property),
                Expression.Constant(value, property.PropertyType));
            return Expression.Lambda<Func<T, bool>>(body, parameter);
        }

        /// <summary>构造 x =&gt; ids.Contains(x.Pk)，仅用于单主键批量删除。</summary>
        public static Expression<Func<T, bool>> BuildIn<T>(PropertyInfo property, IEnumerable<object> values)
        {
            var elementType = property.PropertyType;
            var listType = typeof(List<>).MakeGenericType(elementType);
            var list = (IList)Activator.CreateInstance(listType)!;
            foreach (var value in values)
            {
                list.Add(value);
            }

            var contains = typeof(Enumerable)
                .GetMethods(BindingFlags.Public | BindingFlags.Static)
                .First(m => m.Name == "Contains" && m.GetParameters().Length == 2)
                .MakeGenericMethod(elementType);

            var parameter = Expression.Parameter(typeof(T), "x");
            var body = Expression.Call(
                contains,
                Expression.Constant(list),
                Expression.Property(parameter, property));
            return Expression.Lambda<Func<T, bool>>(body, parameter);
        }
    }

    /// <summary>
    /// DB 错误分类：只有连接/超时/死锁/瞬态错误才触发 L3 熔断；
    /// 唯一键/约束错误属于单行问题，应走单 key 重试/死信，不能熔断整个库。
    /// </summary>
    internal static class DbErrorClassifier
    {
        /// <summary>是否为可重试的瞬时错误。</summary>
        public static bool IsTransient(Exception exception)
        {
            if (exception is TimeoutException)
            {
                return true;
            }

            var message = exception.Message ?? string.Empty;
            return Contains(message, "timeout")
                   || Contains(message, "connection")
                   || Contains(message, "network")
                   || Contains(message, "deadlock")
                   || Contains(message, "unavailable")
                   || Contains(message, "closed")
                   || Contains(message, "transient")
                   || Contains(message, "broken");
        }

        private static bool Contains(string value, string token)
        {
            return value.IndexOf(token, StringComparison.OrdinalIgnoreCase) >= 0;
        }
    }

    /// <summary>
    /// L3 数据库访问层（SqlSugarScope，线程安全）。
    /// 对上层只暴露实体级读写；VERSION 条件、重复键兜底、批量/逐条降级都在这里封装。
    /// 主键支持单列与联合主键：条件统一由 DbExpression.BuildKeyEquals 生成。
    /// </summary>
    internal sealed class SqlSugarDatabase : IDisposable
    {
        /// <summary>
        /// SqlSugarScope 线程安全实例，整个客户端共享；Database.Enabled=false
        /// 或初始化失败时为 null。所有读写都通过它执行。
        /// </summary>
        private readonly SqlSugarScope? _db;

        /// <summary>日志门面：仅用于记录初始化失败与 Dispose 异常。</summary>
        private readonly CacheLog _log;

        /// <summary>按配置创建 SqlSugarScope；初始化失败则 L3 对本进程禁用并记日志。</summary>
        public SqlSugarDatabase(MRedisCacheOptions options, CacheLog log)
        {
            _log = log;
            if (!options.Database.Enabled)
            {
                return;
            }

            try
            {
                var config = new ConnectionConfig
                {
                    ConnectionString = options.Database.ConnectionString,
                    DbType = options.Database.DbType,
                    IsAutoCloseConnection = true,
                    InitKeyType = InitKeyType.Attribute
                };

                _db = new SqlSugarScope(config);
                _db.Ado.CommandTimeOut = options.Database.CommandTimeoutSeconds;
                Enabled = true;
            }
            catch (Exception ex)
            {
                log.Error("SqlSugar initialization failed; L3 disabled for this process.", ex);
                _db = null;
                Enabled = false;
            }
        }

        /// <summary>L3 是否可用。</summary>
        public bool Enabled { get; }

        /// <summary>按联合主键查询单行；未找到返回 null。</summary>
        public async Task<T?> GetAsync<T>(
            IReadOnlyList<object> keyValues,
            IReadOnlyList<PropertyInfo> keyProperties,
            CancellationToken cancellationToken)
            where T : class, new()
        {
            if (_db == null)
            {
                return null;
            }

            cancellationToken.ThrowIfCancellationRequested();
            var where = DbExpression.BuildKeyEquals<T>(keyProperties, keyValues);
            return await _db.Queryable<T>().Where(where).FirstAsync().ConfigureAwait(false);
        }

        /// <summary>
        /// 批量 upsert：
        /// - 无 VERSION：Storageable 一次批量插入/更新（SqlSugar 按实体上的多个 IsPrimaryKey 处理联合主键）；
        /// - 有 VERSION：逐条带版本条件（SqlSugar 无法把“每行不同版本”压成一条批量 SQL）。
        /// </summary>
        public async Task UpsertBatchAsync<T>(
            List<T> entities,
            IReadOnlyList<PropertyInfo> keyProperties,
            PropertyInfo? versionProperty,
            CancellationToken cancellationToken)
            where T : class, new()
        {
            if (_db == null || entities.Count == 0)
            {
                return;
            }

            cancellationToken.ThrowIfCancellationRequested();

            if (versionProperty == null)
            {
                await _db.Storageable(entities).ExecuteCommandAsync().ConfigureAwait(false);
                return;
            }

            foreach (var entity in entities)
            {
                var version = Convert.ToInt64(versionProperty.GetValue(entity));
                await UpsertOneAsync(entity, keyProperties, versionProperty, version, cancellationToken)
                    .ConfigureAwait(false);
            }
        }

        /// <summary>
        /// 单条 upsert：
        /// 有 VERSION 时先 <c>UPDATE ... WHERE PK1=@p1 AND PK2=@p2 AND VERSION &lt; @ver</c>；
        /// 0 行再 INSERT；若 INSERT 撞唯一键，重试一次条件更新（说明并发插入已存在）。
        /// 无 VERSION 时直接 Storageable。
        /// </summary>
        public async Task UpsertOneAsync<T>(
            T entity,
            IReadOnlyList<PropertyInfo> keyProperties,
            PropertyInfo? versionProperty,
            long version,
            CancellationToken cancellationToken)
            where T : class, new()
        {
            if (_db == null)
            {
                return;
            }

            cancellationToken.ThrowIfCancellationRequested();

            if (versionProperty == null)
            {
                await _db.Storageable(entity).ExecuteCommandAsync().ConfigureAwait(false);
                return;
            }

            versionProperty.SetValue(entity, version);

            var keyValues = GetEntityKeyValues(entity, keyProperties);
            var keyWhere = DbExpression.BuildKeyEquals<T>(keyProperties, keyValues);
            var versionWhere = DbExpression.BuildLessThan<T>(versionProperty, version);

            var updated = await _db.Updateable(entity)
                .Where(keyWhere)
                .Where(versionWhere)
                .ExecuteCommandAsync()
                .ConfigureAwait(false);

            if (updated > 0)
            {
                return;
            }

            try
            {
                await _db.Insertable(entity).ExecuteCommandAsync().ConfigureAwait(false);
            }
            catch (Exception ex) when (IsDuplicateKey(ex))
            {
                // 并发插入：再按版本条件更新一次；仍为 0 行说明库里已是更高版本。
                await _db.Updateable(entity)
                    .Where(keyWhere)
                    .Where(versionWhere)
                    .ExecuteCommandAsync()
                    .ConfigureAwait(false);
            }
        }

        /// <summary>
        /// 批量删除：
        /// - 单主键且无 VERSION：IN 一次删除；
        /// - 联合主键或无 VERSION 不满足：逐条按联合条件删除（联合 IN 跨库兼容性差）。
        /// </summary>
        public async Task DeleteBatchAsync<T>(
            List<(object[] KeyValues, long Version)> items,
            IReadOnlyList<PropertyInfo> keyProperties,
            PropertyInfo? versionProperty,
            CancellationToken cancellationToken)
            where T : class, new()
        {
            if (_db == null || items.Count == 0)
            {
                return;
            }

            cancellationToken.ThrowIfCancellationRequested();

            if (versionProperty == null && keyProperties.Count == 1)
            {
                var where = DbExpression.BuildIn<T>(
                    keyProperties[0],
                    items.Select(static x => x.KeyValues[0]));
                await _db.Deleteable<T>().Where(where).ExecuteCommandAsync().ConfigureAwait(false);
                return;
            }

            foreach (var item in items)
            {
                await DeleteOneAsync<T>(
                        item.KeyValues,
                        keyProperties,
                        versionProperty,
                        item.Version,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
        }

        /// <summary>
        /// 单条删除：有 VERSION 时 <c>DELETE ... WHERE PK1=@p1 AND PK2=@p2 AND VERSION &lt; @ver</c>，
        /// 防止旧 tombstone 删掉更新版本的行；无 VERSION 按联合主键删除。
        /// </summary>
        public async Task DeleteOneAsync<T>(
            object[] keyValues,
            IReadOnlyList<PropertyInfo> keyProperties,
            PropertyInfo? versionProperty,
            long version,
            CancellationToken cancellationToken)
            where T : class, new()
        {
            if (_db == null)
            {
                return;
            }

            cancellationToken.ThrowIfCancellationRequested();
            var keyWhere = DbExpression.BuildKeyEquals<T>(keyProperties, keyValues);

            if (versionProperty == null)
            {
                await _db.Deleteable<T>().Where(keyWhere).ExecuteCommandAsync().ConfigureAwait(false);
                return;
            }

            var versionWhere = DbExpression.BuildLessThan<T>(versionProperty, version);
            await _db.Deleteable<T>()
                .Where(keyWhere)
                .Where(versionWhere)
                .ExecuteCommandAsync()
                .ConfigureAwait(false);
        }

        /// <summary>释放 SqlSugarScope 连接池。</summary>
        public void Dispose()
        {
            try
            {
                _db?.Dispose();
            }
            catch (Exception ex)
            {
                _log.Warn("SqlSugar dispose failed.", ex);
            }
        }

        /// <summary>按 keyProperties 顺序读取实体主键值；任一主键为 null 直接抛异常（主键不允许为空）。</summary>
        private static object[] GetEntityKeyValues<T>(T entity, IReadOnlyList<PropertyInfo> keyProperties)
        {
            var values = new object[keyProperties.Count];

            for (var i = 0; i < values.Length; i++)
            {
                var value = keyProperties[i].GetValue(entity);
                if (value == null)
                {
                    throw new InvalidOperationException(
                        "Primary key value is null for " +
                        typeof(T).FullName + "." + keyProperties[i].Name);
                }

                values[i] = value;
            }

            return values;
        }

        /// <summary>
        /// 粗略识别唯一键/主键冲突（跨 SqlServer/MySQL/PostgreSQL/Oracle/SQLite 的常见错误码/关键字）。
        /// 冲突时由调用方重试条件更新，而不是把整批判失败。
        /// </summary>
        private static bool IsDuplicateKey(Exception exception)
        {
            var message = exception.Message;
            if (string.IsNullOrEmpty(message))
            {
                return false;
            }

            return message.IndexOf("duplicate", StringComparison.OrdinalIgnoreCase) >= 0
                   || message.IndexOf("unique", StringComparison.OrdinalIgnoreCase) >= 0
                   || message.IndexOf("PRIMARY", StringComparison.OrdinalIgnoreCase) >= 0
                   || message.IndexOf("ORA-00001", StringComparison.OrdinalIgnoreCase) >= 0
                   || message.IndexOf("23505", StringComparison.OrdinalIgnoreCase) >= 0
                   || message.IndexOf("2627", StringComparison.OrdinalIgnoreCase) >= 0
                   || message.IndexOf("2601", StringComparison.OrdinalIgnoreCase) >= 0;
        }
    }
}

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;

namespace MRedisCache
{
    /// <summary>
    /// 联合主键的 Redis key 编解码器。
    /// <para>
    /// 格式：每个分量编码为 <c>长度:值|</c>，长度是 C# 字符串长度（UTF-16 code unit），
    /// 解析时按长度读取，因此值里可以包含 ':'、'|' 等任意字符，不会产生歧义。
    /// 示例：("FAB01", 12) → "5:FAB01|2:12|"。
    /// 该格式属于缓存 key 的持久契约，发布后不要随意修改，否则旧 key 无法命中。
    /// </para>
    /// </summary>
    public static class CacheKeyCodec
    {
        /// <summary>
        /// 按分量顺序构造联合主键字符串。分量不应为 null（主键值必须存在）。
        /// 支持 string / Guid / 枚举 / bool / 数值 / DateTime / DateTimeOffset 等常见类型。
        /// </summary>
        public static string Build(params object?[] values)
        {
            if (values == null || values.Length == 0)
            {
                throw new ArgumentException("At least one key component is required.", nameof(values));
            }

            var builder = new StringBuilder();
            foreach (var value in values)
            {
                AppendComponent(builder, value);
            }

            return builder.ToString();
        }

        /// <summary>
        /// 解析联合主键字符串为原始分量字符串（不转换成具体类型）。
        /// 格式非法时抛出 FormatException。
        /// </summary>
        public static IReadOnlyList<string> Parse(string key)
        {
            if (key == null)
            {
                throw new ArgumentNullException(nameof(key));
            }

            var parts = new List<string>();
            var index = 0;

            while (index < key.Length)
            {
                var colon = key.IndexOf(':', index);
                if (colon < 0)
                {
                    throw new FormatException("Composite cache key is missing component length: " + key);
                }

                var lengthText = key.Substring(index, colon - index);
                if (!int.TryParse(lengthText, NumberStyles.None, CultureInfo.InvariantCulture, out var length)
                    || length < 0)
                {
                    throw new FormatException("Composite cache key has invalid component length: " + key);
                }

                var valueStart = colon + 1;
                if (valueStart + length > key.Length)
                {
                    throw new FormatException("Composite cache key component is truncated: " + key);
                }

                parts.Add(key.Substring(valueStart, length));
                index = valueStart + length;

                if (index < key.Length)
                {
                    if (key[index] != '|')
                    {
                        throw new FormatException("Composite cache key is missing '|' separator: " + key);
                    }

                    index++;
                }
            }

            if (parts.Count == 0)
            {
                throw new FormatException("Composite cache key is empty.");
            }

            return parts;
        }

        /// <summary>把单个主键分量格式化为稳定的字符串。</summary>
        internal static string FormatComponent(object? value)
        {
            if (value == null)
            {
                return string.Empty;
            }

            if (value is DateTime dateTime)
            {
                return dateTime.ToString("O", CultureInfo.InvariantCulture);
            }

            if (value is DateTimeOffset dateTimeOffset)
            {
                return dateTimeOffset.ToString("O", CultureInfo.InvariantCulture);
            }

            if (value is Guid guid)
            {
                return guid.ToString("D");
            }

            if (value is bool boolean)
            {
                return boolean ? "1" : "0";
            }

            return Convert.ToString(value, CultureInfo.InvariantCulture) ?? string.Empty;
        }

        private static void AppendComponent(StringBuilder builder, object? value)
        {
            var text = FormatComponent(value);
            builder.Append(text.Length).Append(':').Append(text).Append('|');
        }
    }
}

using System;
using System.IO;
using System.Threading.Tasks;
using MRedisCache;
using MRedisCache.Demo;
using SqlSugar;

// 演示入口：
//   不带参数            → L1-only；设置 MREDIS_REDIS 后跑 L1+L2+L3 全链路
//   --multi             → 同进程创建 A/B 两个实例，验证跨实例 L1 同步
//   MREDIS_WAIT_L2=1    → Set 等待 L2 写入结果再返回
//   MREDIS_WORKER_ID=n  → 指定雪花 workerId（同机多实例请设不同值）
var redis = Environment.GetEnvironmentVariable("MREDIS_REDIS");
var useDb = !string.IsNullOrWhiteSpace(redis);
var dbFile = Path.Combine(AppContext.BaseDirectory, "mrediscache-demo.db");
var dbConnection = "Data Source=" + dbFile;

var workerText = Environment.GetEnvironmentVariable("MREDIS_WORKER_ID");
var workerId = int.TryParse(workerText, out var parsedWorkerId) ? parsedWorkerId : 1;

// 演示用 SQLite：库表不存在时由 SqlSugar CodeFirst 建表（生产环境请自行管理 DDL）。
if (useDb)
{
    using var initDb = new SqlSugarScope(new ConnectionConfig
    {
        ConnectionString = dbConnection,
        DbType = DbType.Sqlite,
        IsAutoCloseConnection = true
    });
    initDb.CodeFirst.InitTables<FAB_STATION, FAB_STATION_V, FAB_STATION_COMPOSITE>();
    Console.WriteLine("SQLite: " + dbFile);
}

if (args.Contains("--multi"))
{
    await RunMultiInstanceDemoAsync(redis!, dbConnection, useDb, workerId);
    return;
}

Console.WriteLine(useDb
    ? "模式：L1 + L2(Redis) + L3(SQLite)，WorkerId=" + workerId
    : "模式：仅 L1（未设置 MREDIS_REDIS）。设置后可用 Redis/SQLite 演示三级缓存。");

var options = new MRedisCacheOptions
{
    CacheName = "demo",
    RedisConnectionString = string.IsNullOrWhiteSpace(redis) ? null : redis,
    Database = new DatabaseOptions
    {
        Enabled = useDb,
        DbType = DbType.Sqlite,
        ConnectionString = dbConnection
    },
    Version = new VersionOptions
    {
        WorkerId = workerId
    },
    L2Write = new L2WriteOptions
    {
        Mode = Environment.GetEnvironmentVariable("MREDIS_WAIT_L2") == "1"
            ? L2WriteMode.WaitForL2
            : L2WriteMode.MemoryOnly
    },
    Log = (level, message, exception) =>
    {
        if (level >= CacheLogLevel.Warn)
        {
            Console.WriteLine("[" + level + "] " + message + (exception == null ? string.Empty : " | " + exception.Message));
        }
    },
    Alarm = message => Console.WriteLine("[ALARM] " + message)
};

using var client = MRedisCacheClient.Create(options);
var table = client.GetTable<FAB_STATION>();

// 第一次写：默认 MemoryOnly 只写 L1 即返回，后台尽快刷 L2。
var setResult = table.Set(new FAB_STATION { STATION_ID = "ST01", STATION_NAME = "Station-1" });
Console.WriteLine("Set: " + setResult);

var loaded = table.Get("ST01");
Console.WriteLine("Get: " + (loaded == null ? "<null>" : loaded.STATION_ID + " / " + loaded.STATION_NAME));

// 100 次同 key 写：L1 每次覆盖为最高版本，写泵按 key 合并，DB 最终只落最后一次。
for (var i = 0; i < 100; i++)
{
    table.Set(new FAB_STATION { STATION_ID = "ST01", STATION_NAME = "Station-1-" + i });
}

var latest = table.Get("ST01");
Console.WriteLine("100 次写后 Get: " + (latest == null ? "<null>" : latest.STATION_NAME));
Console.WriteLine("L1 条目数: " + table.LocalCount);
Console.WriteLine("指标: L1Hit=" + client.Metrics.L1Hits +
                  " L2Write=" + client.Metrics.L2WriteSuccess +
                  " Rejected=" + client.Metrics.L2WriteRejected +
                  " Pending=" + client.Metrics.PendingKeys);

// 等待写泵刷 L2 + Leader 落库；正常应在 200ms 轮询 + 批量写内完成。
if (useDb)
{
    Console.WriteLine("等待 L2 刷写 + 落库（<3s 目标）...");
    await Task.Delay(2500);

    using var checkDb = new SqlSugarScope(new ConnectionConfig
    {
        ConnectionString = dbConnection,
        DbType = DbType.Sqlite,
        IsAutoCloseConnection = true
    });

    var row = checkDb.Queryable<FAB_STATION>().Where(x => x.STATION_ID == "ST01").First();
    Console.WriteLine("DB 行: " + (row == null ? "<null>" : row.STATION_ID + " / " + row.STATION_NAME));
}

var removeResult = table.Remove("ST01");
Console.WriteLine("Remove: " + removeResult);
Console.WriteLine("Remove 后 Get: " + (table.Get("ST01") == null ? "<null>" : "仍存在"));

if (useDb)
{
    await Task.Delay(2500);

    using var checkDb = new SqlSugarScope(new ConnectionConfig
    {
        ConnectionString = dbConnection,
        DbType = DbType.Sqlite,
        IsAutoCloseConnection = true
    });

    var count = checkDb.Queryable<FAB_STATION>().Where(x => x.STATION_ID == "ST01").Count();
    Console.WriteLine("Remove 后 DB 行数: " + count);
}

// 可选 VERSION 路径：实体有 long VERSION 属性时，落库自动使用
// UPDATE/DELETE ... WHERE VERSION < @newVer，验证版本递增与条件删除。
if (useDb)
{
    var versioned = client.GetTable<FAB_STATION_V>();
    versioned.Remove("ST-V");
    await Task.Delay(300);

    versioned.Set(new FAB_STATION_V { STATION_ID = "ST-V", STATION_NAME = "V-1" });
    await Task.Delay(2500);

    using var versionDb = new SqlSugarScope(new ConnectionConfig
    {
        ConnectionString = dbConnection,
        DbType = DbType.Sqlite,
        IsAutoCloseConnection = true
    });

    var row1 = versionDb.Queryable<FAB_STATION_V>().Where(x => x.STATION_ID == "ST-V").First();
    Console.WriteLine("VERSION 首次落库: " + (row1 == null
        ? "<null>"
        : "name=" + row1.STATION_NAME + ", version=" + row1.VERSION));

    var firstVersion = row1?.VERSION ?? 0;
    versioned.Set(new FAB_STATION_V { STATION_ID = "ST-V", STATION_NAME = "V-2" });
    await Task.Delay(2500);

    var row2 = versionDb.Queryable<FAB_STATION_V>().Where(x => x.STATION_ID == "ST-V").First();
    Console.WriteLine("VERSION 二次更新: " + (row2 == null
        ? "<null>"
        : "name=" + row2.STATION_NAME + ", version=" + row2.VERSION +
          ", 版本递增=" + (row2.VERSION > firstVersion)));

    versioned.Remove("ST-V");
    await Task.Delay(2500);

    var versionedCount = versionDb.Queryable<FAB_STATION_V>().Where(x => x.STATION_ID == "ST-V").Count();
    Console.WriteLine("VERSION 删除后 DB 行数: " + versionedCount);
}

// 联合主键：FAB_ID + STATION_ID 同时是 SqlSugar 主键和缓存 key 分量。
// 库按 [CacheKey(Order)] 顺序编码成可逆字符串，读/删时反解成两列条件。
if (useDb)
{
    using var compositeDb = new SqlSugarScope(new ConnectionConfig
    {
        ConnectionString = dbConnection,
        DbType = DbType.Sqlite,
        IsAutoCloseConnection = true
    });

    compositeDb.Deleteable<FAB_STATION_COMPOSITE>()
        .Where(x => x.FAB_ID == "FAB01" && x.STATION_ID == "ST01")
        .ExecuteCommand();

    var compositeKey = CacheKeyCodec.Build("FAB01", "ST01");
    var composite = client.GetTable<FAB_STATION_COMPOSITE>();
    composite.Set(new FAB_STATION_COMPOSITE
    {
        FAB_ID = "FAB01",
        STATION_ID = "ST01",
        STATION_NAME = "Composite-1"
    });
    await Task.Delay(2500);

    var loadedComposite = composite.Get(compositeKey);
    Console.WriteLine("联合主键 Get: key=" + compositeKey + " -> " +
                      (loadedComposite == null
                          ? "<null>"
                          : loadedComposite.FAB_ID + " / " + loadedComposite.STATION_ID + " / " +
                            loadedComposite.STATION_NAME));

    var compositeRow = compositeDb.Queryable<FAB_STATION_COMPOSITE>()
        .Where(x => x.FAB_ID == "FAB01" && x.STATION_ID == "ST01")
        .First();
    Console.WriteLine("联合主键 DB 行: " + (compositeRow == null
        ? "<null>"
        : compositeRow.FAB_ID + " / " + compositeRow.STATION_ID + " / " +
          compositeRow.STATION_NAME + " / version=" + compositeRow.VERSION));

    var firstCompositeVersion = compositeRow?.VERSION ?? 0;
    composite.Set(new FAB_STATION_COMPOSITE
    {
        FAB_ID = "FAB01",
        STATION_ID = "ST01",
        STATION_NAME = "Composite-2"
    });
    await Task.Delay(2500);

    var updatedCompositeRow = compositeDb.Queryable<FAB_STATION_COMPOSITE>()
        .Where(x => x.FAB_ID == "FAB01" && x.STATION_ID == "ST01")
        .First();
    Console.WriteLine("联合主键 VERSION 更新: " + (updatedCompositeRow == null
        ? "<null>"
        : updatedCompositeRow.STATION_NAME +
          ", version=" + updatedCompositeRow.VERSION +
          ", 版本递增=" + (updatedCompositeRow.VERSION > firstCompositeVersion)));

    composite.Remove(compositeKey);
    await Task.Delay(2500);
    var compositeCount = compositeDb.Queryable<FAB_STATION_COMPOSITE>()
        .Where(x => x.FAB_ID == "FAB01" && x.STATION_ID == "ST01")
        .Count();
    Console.WriteLine("联合主键删除后 DB 行数: " + compositeCount);
}

Console.WriteLine("最终指标: L2WriteSuccess=" + client.Metrics.L2WriteSuccess +
                  " L2WriteFailed=" + client.Metrics.L2WriteFailed +
                  " FlushSuccess=" + client.Metrics.FlushSuccess +
                  " FlushFailure=" + client.Metrics.FlushFailure +
                  " DeadLetters=" + client.Metrics.DeadLetters);

// 双实例演示：A/B 同 CacheName、不同 workerId，模拟 AA 多活。
// 验证链路：A 写 L1 → 刷 L2 + SPUBLISH → B 收消息 → B 回拉 L2 → B 写 L1。
static async Task RunMultiInstanceDemoAsync(string redis, string dbConnection, bool useDb, int baseWorkerId)
{
    const string id = "ST-MULTI";
    var workerB = (baseWorkerId + 1) & 1023;

    // 两个客户端各自持有 L1/订阅/写泵；Redis 锁保证只有一个成为落库 Leader。
    MRedisCacheOptions CreateOptions(int worker)
    {
        return new MRedisCacheOptions
        {
            CacheName = "demo-multi",
            RedisConnectionString = redis,
            Database = new DatabaseOptions
            {
                Enabled = useDb,
                DbType = DbType.Sqlite,
                ConnectionString = dbConnection
            },
            Version = new VersionOptions { WorkerId = worker },
            Log = (level, message, exception) =>
            {
                if (level >= CacheLogLevel.Warn)
                {
                    Console.WriteLine("[" + level + "] " + message + (exception == null ? string.Empty : " | " + exception.Message));
                }
            },
            Alarm = message => Console.WriteLine("[ALARM] " + message)
        };
    }

    using var clientA = MRedisCacheClient.Create(CreateOptions(baseWorkerId));
    using var clientB = MRedisCacheClient.Create(CreateOptions(workerB));
    var tableA = clientA.GetTable<FAB_STATION>();
    var tableB = clientB.GetTable<FAB_STATION>();

    Console.WriteLine("双实例模式：A worker=" + baseWorkerId + "，B worker=" + workerB);

    // 清一次旧状态，确保从“不存在”开始。
    tableA.Remove(id);
    await Task.Delay(300);

    // 先让 B 的 L1 缓存 v1，后面才能测到“跨实例更新 L1”的延迟，而不是 L2 回源延迟。
    tableA.Set(new FAB_STATION { STATION_ID = id, STATION_NAME = "v1" });

    var sawV1 = await WaitUntilAsync(() => tableB.Get(id)?.STATION_NAME == "v1", 3000);
    Console.WriteLine("B 初始读取 v1: " + sawV1);

    // 更新：B 的 L1 已有 v1，收到 pub/sub 后回拉 L2 并覆盖为 v2。
    tableA.Set(new FAB_STATION { STATION_ID = id, STATION_NAME = "v2" });
    var sw = System.Diagnostics.Stopwatch.StartNew();
    var sawV2 = await WaitUntilAsync(() => tableB.Get(id)?.STATION_NAME == "v2", 3000);
    sw.Stop();
    Console.WriteLine("跨实例更新可见: " + sawV2 + "，耗时 " + sw.Elapsed.TotalMilliseconds.ToString("F2") + "ms");

    // 删除：B 收到 Delete 直接落 tombstone，不需要回拉 L2。
    tableA.Remove(id);
    sw.Restart();
    var sawDelete = await WaitUntilAsync(() => tableB.Get(id) == null, 3000);
    sw.Stop();
    Console.WriteLine("跨实例删除可见: " + sawDelete + "，耗时 " + sw.Elapsed.TotalMilliseconds.ToString("F2") + "ms");

    if (useDb)
    {
        await Task.Delay(2500);
        using var checkDb = new SqlSugarScope(new ConnectionConfig
        {
            ConnectionString = dbConnection,
            DbType = DbType.Sqlite,
            IsAutoCloseConnection = true
        });
        var count = checkDb.Queryable<FAB_STATION>().Where(x => x.STATION_ID == id).Count();
        Console.WriteLine("双实例删除后 DB 行数: " + count);
    }

    Console.WriteLine("A 指标: L2Write=" + clientA.Metrics.L2WriteSuccess +
                      " Flush=" + clientA.Metrics.FlushSuccess +
                      " Rejected=" + clientA.Metrics.L2WriteRejected +
                      " Leader=" + clientA.Metrics.IsLeader);
    Console.WriteLine("B 指标: L2Write=" + clientB.Metrics.L2WriteSuccess +
                      " Flush=" + clientB.Metrics.FlushSuccess +
                      " Rejected=" + clientB.Metrics.L2WriteRejected +
                      " Leader=" + clientB.Metrics.IsLeader);
}

// 高频轮询直到条件成立或超时。用 Yield + 短自旋代替 Task.Delay(1)，
// 避免 Windows 定时器分辨率把测量值放大到 ~15ms。
static async Task<bool> WaitUntilAsync(Func<bool> condition, int timeoutMs)
{
    var stopwatch = System.Diagnostics.Stopwatch.StartNew();
    while (stopwatch.ElapsedMilliseconds < timeoutMs)
    {
        if (condition())
        {
            return true;
        }

        // Task.Delay(1) 在 Windows 上可能被定时器分辨率放大到 ~15ms；这里用 Yield + 短自旋。
        Thread.SpinWait(200);
        await Task.Yield();
    }

    return condition();
}

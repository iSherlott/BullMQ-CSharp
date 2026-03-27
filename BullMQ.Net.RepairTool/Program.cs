using System.Text.Json;
using BullMQ.Net.Core;
using BullMQ.Net.State;
using StackExchange.Redis;

namespace BullMQ.Net.RepairTool;

internal static class Program
{
    private const string DefaultQueueEnvVar = "BULLMQ_TEST_QUEUE";

    private static async Task<int> Main(string[] args)
    {
        var queue = GetArg(args, "--queue")
                    ?? Environment.GetEnvironmentVariable(DefaultQueueEnvVar)
                    ?? "BULLMQ_TEST_QUEUE";

        var mode = (GetArg(args, "--mode") ?? "sets").Trim();

        var maxJobsArg = GetArg(args, "--maxJobs");
        var maxJobs = int.TryParse(maxJobsArg, out var parsedMax) ? parsedMax : (int?)null;

        var fromIdArg = GetArg(args, "--fromId");
        var toIdArg = GetArg(args, "--toId");
        var fromId = long.TryParse(fromIdArg, out var parsedFrom) ? parsedFrom : (long?)null;
        var toId = long.TryParse(toIdArg, out var parsedTo) ? parsedTo : (long?)null;

        Console.WriteLine($"Repairing UI JSON fields for queue: {queue}");
        Console.WriteLine($"Mode: {mode}");

        var options = BullMqConfiguration.LoadFromAppSettings();
        await using var mux = await ConnectionMultiplexer.ConnectAsync(options.Redis.ConnectionString);
        var db = mux.GetDatabase(options.Redis.Db);

        var keys = new RedisKeys(options.Redis.KeyPrefix, queue);

        var fixedJobs = 0;
        var inspected = 0;

        if (string.Equals(mode, "idrange", StringComparison.OrdinalIgnoreCase))
        {
            var currentIdValue = await db.StringGetAsync(keys.Id);
            if (currentIdValue.IsNull)
            {
                Console.WriteLine("No id counter found for this queue (key missing). Nothing to do.");
                return 0;
            }

            if (!long.TryParse(currentIdValue.ToString(), out var currentId) || currentId <= 0)
            {
                Console.WriteLine($"Invalid id counter value: {currentIdValue}");
                return 1;
            }

            var start = Math.Max(1, fromId ?? 1);
            var end = Math.Min(currentId, toId ?? currentId);
            Console.WriteLine($"Scanning job ids from {start} to {end} (currentId={currentId})");

            for (var id = start; id <= end; id++)
            {
                inspected++;
                if (maxJobs is not null && inspected > maxJobs.Value)
                {
                    break;
                }

                var changed = await RepairJobAsync(db, keys.Job(id.ToString()), id.ToString());
                if (changed) fixedJobs++;
            }
        }
        else
        {
            var jobIds = new HashSet<string>(StringComparer.Ordinal);
            await AddListIdsAsync(db, keys.Wait, jobIds, maxJobs);
            await AddListIdsAsync(db, keys.Active, jobIds, maxJobs);
            await AddZSetIdsAsync(db, keys.Delayed, jobIds, maxJobs);
            await AddZSetIdsAsync(db, keys.Completed, jobIds, maxJobs);
            await AddZSetIdsAsync(db, keys.Failed, jobIds, maxJobs);

            Console.WriteLine($"Found {jobIds.Count} job ids to inspect.");

            foreach (var id in jobIds)
            {
                inspected++;
                if (maxJobs is not null && inspected > maxJobs.Value)
                {
                    break;
                }

                var changed = await RepairJobAsync(db, keys.Job(id), id);
                if (changed) fixedJobs++;
            }
        }

        Console.WriteLine($"Done. Inspected={inspected} Fixed={fixedJobs}.");
        return 0;
    }

    private static string? GetArg(string[] args, string name)
    {
        for (var i = 0; i < args.Length; i++)
        {
            if (!string.Equals(args[i], name, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (i + 1 >= args.Length)
            {
                return "";
            }

            return args[i + 1];
        }

        return null;
    }

    private static async Task AddListIdsAsync(IDatabase db, RedisKey key, HashSet<string> ids, int? max)
    {
        RedisValue[] range;
        try
        {
            range = await db.ListRangeAsync(key, 0, -1);
        }
        catch
        {
            return;
        }

        foreach (var v in range)
        {
            if (v.IsNull) continue;
            ids.Add(v.ToString());
            if (max is not null && ids.Count >= max.Value) return;
        }
    }

    private static async Task AddZSetIdsAsync(IDatabase db, RedisKey key, HashSet<string> ids, int? max)
    {
        RedisValue[] range;
        try
        {
            range = await db.SortedSetRangeByRankAsync(key, 0, -1);
        }
        catch
        {
            return;
        }

        foreach (var v in range)
        {
            if (v.IsNull) continue;
            ids.Add(v.ToString());
            if (max is not null && ids.Count >= max.Value) return;
        }
    }

    private static async Task<bool> RepairJobAsync(IDatabase db, RedisKey jobKey, string jobId)
    {
        // Fields bull-board/bull/bullmq adapters commonly JSON.parse
        RedisValue[] values;
        try
        {
            values = await db.HashGetAsync(jobKey, new RedisValue[] { "opts", "data", "stacktrace", "returnvalue" });
        }
        catch
        {
            return false;
        }

        // If the hash doesn't exist, HashGet returns Null for all fields.
        if (values.All(v => v.IsNull))
        {
            var nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            var placeholderReason = "Missing job hash; recreated by BullMQ.Net.RepairTool";
            var hash = new HashEntry[]
            {
                new("id", jobId),
                new("name", "default"),
                new("data", "{}"),
                new("opts", "{}"),
                new("attemptsMade", 0),
                new("attempts", 1),
                new("delay", 0),
                new("timestamp", nowMs),
                new("processedOn", 0),
                new("finishedOn", nowMs),
                new("failedReason", placeholderReason),
                new("stacktrace", JsonSerializer.Serialize(new[] { placeholderReason })),
                new("returnvalue", "null"),
                new("removeOnComplete", 0),
                new("removeOnFail", 0),
            };

            await db.HashSetAsync(jobKey, hash);
            return true;
        }

        var optsRaw = (string?)values[0];
        var dataRaw = (string?)values[1];
        var stacktraceRaw = (string?)values[2];
        var returnvalueRaw = (string?)values[3];

        var updates = new List<HashEntry>(capacity: 4);

        // opts MUST be a JSON object
        if (!IsJsonObject(optsRaw))
        {
            updates.Add(new HashEntry("opts", "{}"));
        }

        // stacktrace MUST be a JSON array
        if (!IsJsonArray(stacktraceRaw))
        {
            var repaired = string.IsNullOrWhiteSpace(stacktraceRaw)
                ? "[]"
                : JsonSerializer.Serialize(new[] { stacktraceRaw });
            updates.Add(new HashEntry("stacktrace", repaired));
        }

        // returnvalue can be any JSON literal/object/array
        if (!IsValidJson(returnvalueRaw))
        {
            updates.Add(new HashEntry("returnvalue", "null"));
        }

        // data can be any JSON; if invalid, store as a JSON string so JSON.parse still works.
        if (!IsValidJson(dataRaw))
        {
            var repaired = dataRaw is null ? "null" : JsonSerializer.Serialize(dataRaw);
            updates.Add(new HashEntry("data", repaired));
        }

        if (updates.Count == 0)
        {
            return false;
        }

        await db.HashSetAsync(jobKey, updates.ToArray());
        return true;
    }

    private static bool IsValidJson(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw)) return false;
        try
        {
            using var doc = JsonDocument.Parse(raw);
            _ = doc.RootElement.ValueKind;
            return true;
        }
        catch
        {
            return false;
        }
    }

    private static bool IsJsonObject(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw)) return false;
        try
        {
            using var doc = JsonDocument.Parse(raw);
            return doc.RootElement.ValueKind == JsonValueKind.Object;
        }
        catch
        {
            return false;
        }
    }

    private static bool IsJsonArray(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw)) return false;
        try
        {
            using var doc = JsonDocument.Parse(raw);
            return doc.RootElement.ValueKind == JsonValueKind.Array;
        }
        catch
        {
            return false;
        }
    }
}

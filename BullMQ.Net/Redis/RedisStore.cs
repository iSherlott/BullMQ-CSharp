using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Core;
using BullMQ.Net.Models;
using BullMQ.Net.State;
using BullMQ.Net.Utils;
using StackExchange.Redis;

namespace BullMQ.Net.Redis;

public sealed class RedisStore : IAsyncDisposable
{
    private readonly BullMqOptions _options;
    private readonly ConnectionMultiplexer _mux;
    private readonly IDatabase _db;
    private readonly RedisCapabilityDetector.Capabilities _caps;

    public RedisStore(BullMqOptions options)
    {
        _options = options;
        _mux = ConnectionMultiplexer.Connect(_options.Redis.ConnectionString);
        _db = _mux.GetDatabase(_options.Redis.Db);
        _caps = RedisCapabilityDetector.Detect(_db);
        RedisCapabilityDetector.WarnIfDegraded(_caps);
    }

    public RedisStore(BullMqOptions options, ConnectionMultiplexer mux)
    {
        _options = options;
        _mux = mux;
        _db = _mux.GetDatabase(_options.Redis.Db);
        _caps = RedisCapabilityDetector.Detect(_db);
        RedisCapabilityDetector.WarnIfDegraded(_caps);
    }

    public ValueTask DisposeAsync() => _mux.DisposeAsync();

    private RedisKeys Keys(string queue) => new(_options.Redis.KeyPrefix, queue);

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

    public async Task<string> PublishAsync(string queue, string name, string dataJson, PublishOptions? overrideOptions, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();

        var keys = Keys(queue);
        var nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        var jobId = await _db.StringIncrementAsync(keys.Id).ConfigureAwait(false);
        var id = jobId.ToString(CultureInfo.InvariantCulture);

        var opts = ResolveOptions(overrideOptions);
        var delayMs = Math.Max(0, opts.Delay);

        // Some producers (or dashboards) may pass non-JSON data. Bull/BullMQ UIs expect JSON.parse-able strings.
        // If the payload is not valid JSON, store it as a JSON string literal.
        if (!IsValidJson(dataJson))
        {
            dataJson = JsonSerializer.Serialize(dataJson);
        }

        // Some UIs (dashboards) expect Bull-style fields like "opts" and "stacktrace" to exist and be valid JSON.
        var optsJson = JsonSerializer.Serialize(new
        {
            attempts = opts.Attempts,
            delay = delayMs,
            removeOnComplete = opts.RemoveOnComplete,
            removeOnFail = opts.RemoveOnFail,
        });

        var hash = new HashEntry[]
        {
            new("id", id),
            new("name", name),
            new("data", dataJson),
            new("opts", optsJson),
            new("attemptsMade", 0),
            new("attempts", opts.Attempts),
            new("delay", delayMs),
            new("timestamp", nowMs),
            new("processedOn", 0),
            new("finishedOn", 0),
            new("failedReason", ""),
            new("stacktrace", "[]"),
            new("returnvalue", "null"),
            new("removeOnComplete", opts.RemoveOnComplete ? 1 : 0),
            new("removeOnFail", opts.RemoveOnFail ? 1 : 0),
        };

        var jobKey = keys.Job(id);

        var batch = _db.CreateBatch();
        var setTask = batch.HashSetAsync(jobKey, hash);

        Task enqueueTask;
        if (delayMs > 0)
        {
            var due = nowMs + delayMs;
            enqueueTask = batch.SortedSetAddAsync(keys.Delayed, id, due);
        }
        else
        {
            enqueueTask = batch.ListLeftPushAsync(keys.Wait, id);
        }

        batch.Execute();
        await Task.WhenAll(setTask, enqueueTask).ConfigureAwait(false);

        return id;
    }

    public async Task<(string? jobId, JobHash? job)> ConsumeMoveToActiveAsync(string queue, TimeSpan timeout, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var keys = Keys(queue);

        RedisValue moved;

        if (_caps.SupportsBlmove)
        {
            var step = Math.Max(1, (int)Math.Ceiling(timeout.TotalSeconds));
            var result = await _db.ExecuteAsync("BLMOVE", keys.Wait, keys.Active, "RIGHT", "LEFT", step).ConfigureAwait(false);
            if (result.IsNull)
            {
                return (null, null);
            }

            moved = (RedisValue)result.ToString();
        }
        else
        {
            // No Lua dependency: use atomic RPOPLPUSH and poll up to timeout.
            var until = DateTimeOffset.UtcNow + timeout;
            while (true)
            {
                ct.ThrowIfCancellationRequested();

                var r = await _db.ListRightPopLeftPushAsync(keys.Wait, keys.Active).ConfigureAwait(false);
                if (!r.IsNull)
                {
                    moved = r;
                    break;
                }

                if (DateTimeOffset.UtcNow >= until)
                {
                    return (null, null);
                }

                await Task.Delay(TimeSpan.FromMilliseconds(50), ct).ConfigureAwait(false);
            }
        }

        var jobId = moved.ToString();
        var job = await GetJobAsync(queue, jobId).ConfigureAwait(false);
        if (job is null)
        {
            // Shouldn't happen; keep it active to avoid losing it.
            return (jobId, null);
        }

        var nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        await _db.HashSetAsync(keys.Job(jobId), new HashEntry[] { new("processedOn", nowMs) }).ConfigureAwait(false);

        return (jobId, job);
    }

    public async Task CompleteAsync(string queue, string jobId, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var keys = Keys(queue);
        var jobKey = keys.Job(jobId);

        var nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        // Remove from active list.
        await _db.ListRemoveAsync(keys.Active, jobId, count: 1).ConfigureAwait(false);

        await _db.HashSetAsync(jobKey, new HashEntry[]
        {
            new("finishedOn", nowMs),
            new("failedReason", ""),
        }).ConfigureAwait(false);

        await _db.SortedSetAddAsync(keys.Completed, jobId, nowMs).ConfigureAwait(false);

        var remove = await GetBooleanFieldAsync(jobKey, "removeOnComplete").ConfigureAwait(false);
        if (remove)
        {
            await _db.KeyDeleteAsync(jobKey).ConfigureAwait(false);
        }
    }

    public async Task FailAsync(string queue, string jobId, string reason, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var keys = Keys(queue);
        var jobKey = keys.Job(jobId);

        var attemptsMade = (int?)await GetLongFieldAsync(jobKey, "attemptsMade").ConfigureAwait(false) ?? 0;
        var attempts = (int?)await GetLongFieldAsync(jobKey, "attempts").ConfigureAwait(false) ?? _options.DefaultOptions.Attempts;

        attemptsMade++;

        // Keep stacktrace JSON valid for UI consumption.
        var stacktraceJson = JsonSerializer.Serialize(new[] { reason });

        await _db.HashSetAsync(jobKey, new HashEntry[]
        {
            new("attemptsMade", attemptsMade),
            new("failedReason", reason),
            new("stacktrace", stacktraceJson),
        }).ConfigureAwait(false);

        // Remove from active list.
        await _db.ListRemoveAsync(keys.Active, jobId, count: 1).ConfigureAwait(false);

        if (attemptsMade < attempts)
        {
            // Retry: back to wait.
            await _db.ListLeftPushAsync(keys.Wait, jobId).ConfigureAwait(false);
            return;
        }

        // Permanent failure.
        var nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        await _db.HashSetAsync(jobKey, new HashEntry[] { new("finishedOn", nowMs) }).ConfigureAwait(false);
        await _db.SortedSetAddAsync(keys.Failed, jobId, nowMs).ConfigureAwait(false);

        var removeOnFail = await GetBooleanFieldAsync(jobKey, "removeOnFail").ConfigureAwait(false);
        if (removeOnFail)
        {
            await _db.KeyDeleteAsync(jobKey).ConfigureAwait(false);
        }
    }

    public async Task<int> PromoteDueDelayedAsync(string queue, int maxToPromote, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var keys = Keys(queue);
        var nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        // Pull a bounded set of due jobs and promote to wait.
        var due = await _db.SortedSetRangeByScoreAsync(keys.Delayed, double.NegativeInfinity, nowMs, Exclude.None, Order.Ascending, 0, maxToPromote).ConfigureAwait(false);
        if (due.Length == 0)
        {
            return 0;
        }

        var promoted = 0;
        foreach (var idVal in due)
        {
            ct.ThrowIfCancellationRequested();
            var removed = await _db.SortedSetRemoveAsync(keys.Delayed, idVal).ConfigureAwait(false);
            if (!removed) continue;
            await _db.ListLeftPushAsync(keys.Wait, idVal).ConfigureAwait(false);
            promoted++;
        }

        return promoted;
    }

    public async Task<int> RecoverStalledAsync(string queue, TimeSpan stallTimeout, int maxToRecover, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var keys = Keys(queue);
        var nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var threshold = nowMs - (long)stallTimeout.TotalMilliseconds;

        // Scan active list (bounded) and move stalled back to wait.
        // We use a range read to avoid blocking.
        var active = await _db.ListRangeAsync(keys.Active, 0, maxToRecover - 1).ConfigureAwait(false);
        if (active.Length == 0) return 0;

        var recovered = 0;
        foreach (var idVal in active)
        {
            ct.ThrowIfCancellationRequested();
            var jobKey = keys.Job(idVal!);
            var processedOn = await GetLongFieldAsync(jobKey, "processedOn").ConfigureAwait(false) ?? 0;
            if (processedOn == 0) continue;
            if (processedOn > threshold) continue;

            // Remove one occurrence from active and push back to wait.
            var removed = await _db.ListRemoveAsync(keys.Active, idVal, count: 1).ConfigureAwait(false);
            if (removed > 0)
            {
                await _db.ListLeftPushAsync(keys.Wait, idVal).ConfigureAwait(false);
                recovered++;
            }
        }

        return recovered;
    }

    public async Task<JobHash?> GetJobAsync(string queue, string jobId)
    {
        var keys = Keys(queue);
        var jobKey = keys.Job(jobId);

        var entries = await _db.HashGetAllAsync(jobKey).ConfigureAwait(false);
        if (entries.Length == 0) return null;

        string GetString(string field)
        {
            var v = entries.FirstOrDefault(e => e.Name == field).Value;
            return v.IsNull ? "" : v.ToString();
        }

        long GetLong(string field)
        {
            var v = entries.FirstOrDefault(e => e.Name == field).Value;
            if (v.IsNull) return 0;
            if (long.TryParse(v.ToString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var l)) return l;
            return 0;
        }

        int GetInt(string field) => (int)GetLong(field);

        var job = new JobHash
        {
            Id = GetString("id"),
            Name = GetString("name"),
            Data = GetString("data"),
            AttemptsMade = GetInt("attemptsMade"),
            Attempts = GetInt("attempts"),
            Delay = GetInt("delay"),
            Timestamp = GetLong("timestamp"),
            ProcessedOn = GetLong("processedOn"),
            FinishedOn = GetLong("finishedOn"),
            FailedReason = GetString("failedReason"),
            RemoveOnComplete = GetLong("removeOnComplete") == 1,
            RemoveOnFail = GetLong("removeOnFail") == 1,
        };

        return job;
    }

    private (int Attempts, int Delay, bool RemoveOnComplete, bool RemoveOnFail) ResolveOptions(PublishOptions? o)
    {
        var attempts = o?.Attempts ?? _options.DefaultOptions.Attempts;
        var delay = o?.Delay ?? _options.DefaultOptions.Delay;
        var removeOnComplete = o?.RemoveOnComplete ?? _options.DefaultOptions.RemoveOnComplete;
        var removeOnFail = o?.RemoveOnFail ?? _options.DefaultOptions.RemoveOnFail;
        if (attempts < 0) attempts = 0;
        if (delay < 0) delay = 0;
        return (attempts, delay, removeOnComplete, removeOnFail);
    }

    private async Task<long?> GetLongFieldAsync(string key, string field)
    {
        var v = await _db.HashGetAsync(key, field).ConfigureAwait(false);
        if (v.IsNull) return null;
        if (long.TryParse(v.ToString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var l)) return l;
        return null;
    }

    private async Task<bool> GetBooleanFieldAsync(string key, string field)
    {
        var l = await GetLongFieldAsync(key, field).ConfigureAwait(false);
        return l == 1;
    }
}

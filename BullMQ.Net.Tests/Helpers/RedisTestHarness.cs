using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Core;
using BullMQ.Net.Redis;
using StackExchange.Redis;

namespace BullMQ.Net.Tests.Helpers;

public sealed class RedisTestHarness : IAsyncDisposable
{
    public BullMqOptions Options { get; }
    public RedisStore Store { get; }

    private readonly ConnectionMultiplexer _mux;
    private readonly bool _ownsMux;

    public RedisTestHarness(BullMqOptions options)
    {
        Options = options;
        _mux = ConnectValidated(options.Redis.ConnectionString, options.Redis.Db);
        _ownsMux = true;
        Store = new RedisStore(options, _mux);
    }

    public RedisTestHarness(BullMqOptions options, ConnectionMultiplexer mux, bool ownsMux)
    {
        Options = options;
        _mux = mux;
        _ownsMux = ownsMux;
        Store = new RedisStore(options, _mux);
    }

    private static ConnectionMultiplexer ConnectValidated(string connectionString, int db)
    {
        var cfg = ConfigurationOptions.Parse(connectionString);
        cfg.AbortOnConnectFail = false;
        cfg.ConnectRetry = 1;
        cfg.ConnectTimeout = 750;
        cfg.SyncTimeout = 5000;

        var mux = ConnectionMultiplexer.Connect(cfg);

        // Force an early connectivity check so failures are immediate.
        mux.GetDatabase(db).Ping();

        return mux;
    }

    public static BullMqOptions LoadOptions()
    {
        var opts = BullMqConfiguration.LoadFromAppSettings();
        // Ensure prefix isolated per test run.
        if (string.IsNullOrWhiteSpace(opts.Redis.KeyPrefix))
        {
            opts.Redis.KeyPrefix = "bull_test";
        }
        return opts;
    }

    public async Task CleanupQueueAsync(string queue, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        var db = _mux.GetDatabase(Options.Redis.Db);

        // Deterministic cleanup only: avoid SCAN/KEYS on shared/remote Redis.
        // This test queue is shared and does not need full deletion; we only reset the runtime buffers
        // that could make a test pick up leftover jobs from a previous run.
        await db.KeyDeleteAsync(new RedisKey[]
        {
            $"{Options.Redis.KeyPrefix}:{queue}:wait",
            $"{Options.Redis.KeyPrefix}:{queue}:active",
            $"{Options.Redis.KeyPrefix}:{queue}:delayed",
        }).ConfigureAwait(false);
    }

    public ValueTask DisposeAsync() => _ownsMux ? _mux.DisposeAsync() : ValueTask.CompletedTask;
}

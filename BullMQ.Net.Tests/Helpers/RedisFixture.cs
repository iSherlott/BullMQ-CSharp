using System;
using BullMQ.Net.Core;
using StackExchange.Redis;
using Xunit;

namespace BullMQ.Net.Tests.Helpers;

public sealed class RedisFixture : IAsyncLifetime
{
    public BullMqOptions Options { get; }
    public string TestQueue { get; }
    public ConnectionMultiplexer Mux => _mux ?? throw new InvalidOperationException("RedisFixture not initialized");

    private ConnectionMultiplexer? _mux;
    private ConfigurationOptions? _cfg;

    public RedisFixture()
    {
        Options = RedisTestHarness.LoadOptions();

        // All integration tests must run against this single queue name.
        TestQueue = Environment.GetEnvironmentVariable("BULLMQ_TEST_QUEUE")?.Trim() switch
        {
            { Length: > 0 } q => q,
            _ => "BULLMQ_TEST_QUEUE",
        };

        _cfg = ConfigurationOptions.Parse(Options.Redis.ConnectionString);
        _cfg.AbortOnConnectFail = true;
        _cfg.ConnectRetry = 0;
        _cfg.ConnectTimeout = 750;
        // Keep connect fail-fast, but allow normal commands some breathing room on remote Redis.
        _cfg.SyncTimeout = 5000;
    }

    public RedisTestHarness CreateHarness() => new(Options, Mux, ownsMux: false);

    public async Task InitializeAsync()
    {
        try
        {
            _mux = await ConnectionMultiplexer.ConnectAsync(_cfg!).ConfigureAwait(false);
            await _mux.GetDatabase(Options.Redis.Db).PingAsync().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            throw new Exception(
                "Redis is required for tests. Start Redis on localhost:6379 (e.g. docker run -p 6379:6379 redis:7).",
                ex);
        }
    }

    public async Task DisposeAsync()
    {
        if (_mux is not null)
        {
            await _mux.DisposeAsync();
        }
    }
}

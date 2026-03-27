using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Tests.Helpers;
using BullMQ.Net.Tests.Interfaces;
using Xunit;

namespace BullMQ.Net.Tests.Scenarios;

[Collection(RedisCollection.Name)]
public sealed class Scenario06_ConcurrencyTests
{
    private readonly RedisFixture _redis;

    public Scenario06_ConcurrencyTests(RedisFixture redis)
    {
        _redis = redis;
    }

    [Fact]
    public async Task MultipleConsumers_ProcessDistinctJobs_NoLoss()
    {
        await using var harness = _redis.CreateHarness();
        var queue = _redis.TestQueue;
        await harness.CleanupQueueAsync(queue);

        var publisher = new Publisher<IUserCreated>(harness.Store);
        var consumer1 = new Consumer<IUserCreated>(harness.Store);
        var consumer2 = new Consumer<IUserCreated>(harness.Store);

        const int total = 20;
        for (var i = 0; i < total; i++)
        {
            _ = await publisher.PublishAsync(queue, new UserCreated { UserId = $"u{i}", Email = $"e{i}@x.com" });
        }

        var processed = 0;
        using var cts = new CancellationTokenSource();

        Task Runner(Consumer<IUserCreated> c) => Task.Run(() => c.StartAsync(queue, new TestHandler<IUserCreated>((_, __, ___) =>
        {
            var n = Interlocked.Increment(ref processed);
            if (n >= total) cts.Cancel();
            return Task.CompletedTask;
        }), cts.Token));

        var t1 = Runner(consumer1);
        var t2 = Runner(consumer2);

        try { await Task.WhenAll(t1, t2); } catch { }

        Assert.Equal(total, processed);
    }
}

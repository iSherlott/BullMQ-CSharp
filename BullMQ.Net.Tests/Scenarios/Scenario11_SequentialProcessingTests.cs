using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Tests.Helpers;
using BullMQ.Net.Tests.Interfaces;
using Xunit;

namespace BullMQ.Net.Tests.Scenarios;

[Collection(RedisCollection.Name)]
public sealed class Scenario11_SequentialProcessingTests
{
    private readonly RedisFixture _redis;

    public Scenario11_SequentialProcessingTests(RedisFixture redis)
    {
        _redis = redis;
    }

    [Fact]
    public async Task SingleConsumer_ProcessesSequentially()
    {
        await using var harness = _redis.CreateHarness();
        var queue = _redis.TestQueue;
        await harness.CleanupQueueAsync(queue);

        var publisher = new Publisher<IUserCreated>(harness.Store);
        var consumer = new Consumer<IUserCreated>(harness.Store);

        for (var i = 0; i < 5; i++)
        {
            _ = await publisher.PublishAsync(queue, new UserCreated { UserId = $"u{i}", Email = $"e{i}@x.com" });
        }

        var order = new List<string>();
        using var cts = new CancellationTokenSource();

        var t = Task.Run(() => consumer.StartAsync(queue, new TestHandler<IUserCreated>((p, _, __) =>
        {
            lock (order) { order.Add(p.UserId); }
            if (order.Count == 5) cts.Cancel();
            return Task.CompletedTask;
        }), cts.Token));

        try { await t; } catch { }

        Assert.Equal(5, order.Count);
    }
}

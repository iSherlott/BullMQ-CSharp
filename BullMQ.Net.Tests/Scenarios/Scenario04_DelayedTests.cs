using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Tests.Helpers;
using BullMQ.Net.Tests.Interfaces;
using Xunit;

namespace BullMQ.Net.Tests.Scenarios;

[Collection(RedisCollection.Name)]
public sealed class Scenario04_DelayedTests
{
    private readonly RedisFixture _redis;

    public Scenario04_DelayedTests(RedisFixture redis)
    {
        _redis = redis;
    }

    [Fact]
    public async Task DelayedJob_IsPromoted_ThenConsumed()
    {
        await using var harness = _redis.CreateHarness();
        var queue = _redis.TestQueue;
        await harness.CleanupQueueAsync(queue);

        var publisher = new Publisher<IUserCreated>(harness.Store);
        var consumer = new Consumer<IUserCreated>(harness.Store);
        var scheduler = new BullMqScheduler(harness.Store);

        using var cts = new CancellationTokenSource();
        var handled = 0;

        var schedulerTask = Task.Run(() => scheduler.RunAsync(queue, promoteInterval: System.TimeSpan.FromMilliseconds(50), stallInterval: System.TimeSpan.FromMilliseconds(50), stallTimeout: System.TimeSpan.FromSeconds(5), ct: cts.Token));
        var consumerTask = Task.Run(() => consumer.StartAsync(queue, new TestHandler<IUserCreated>((_, __, ___) =>
        {
            Interlocked.Increment(ref handled);
            cts.Cancel();
            return Task.CompletedTask;
        }), cts.Token));

        var id = await publisher.PublishAsync(queue, new UserCreated { UserId = "u4", Email = "e4@x.com" }, new TestConsumerConfig { Delay = 200 }.ToPublishOptions());

        try { await Task.WhenAll(schedulerTask, consumerTask); } catch { }

        Assert.Equal(1, handled);
        var job = await harness.Store.GetJobAsync(queue, id);
        Assert.NotNull(job);
        Assert.True(job!.ProcessedOn > 0);
    }
}

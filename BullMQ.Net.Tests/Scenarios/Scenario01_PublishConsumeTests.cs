using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Tests.Helpers;
using BullMQ.Net.Tests.Interfaces;
using Xunit;

namespace BullMQ.Net.Tests.Scenarios;

[Collection(RedisCollection.Name)]
public sealed class Scenario01_PublishConsumeTests
{
    private readonly RedisFixture _redis;

    public Scenario01_PublishConsumeTests(RedisFixture redis)
    {
        _redis = redis;
    }

    [Fact]
    public async Task Publish_ThenConsume_Succeeds()
    {
        await using var harness = _redis.CreateHarness();
        var queue = _redis.TestQueue;
        await harness.CleanupQueueAsync(queue);

        var publisher = new Publisher<IUserCreated>(harness.Store);
        var consumer = new Consumer<IUserCreated>(harness.Store);

        var handled = 0;
        using var cts = new CancellationTokenSource();

        var consumerTask = Task.Run(() => consumer.StartAsync(queue, new TestHandler<IUserCreated>((p, _, _) =>
        {
            Interlocked.Increment(ref handled);
            cts.Cancel();
            return Task.CompletedTask;
        }), cts.Token));

        _ = await publisher.PublishAsync(queue, new UserCreated { UserId = "u1", Email = "e@x.com" });

        try { await consumerTask; } catch { /* cancellation */ }

        Assert.Equal(1, handled);
    }
}

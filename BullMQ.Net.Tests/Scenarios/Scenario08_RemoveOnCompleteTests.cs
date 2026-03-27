using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Tests.Helpers;
using BullMQ.Net.Tests.Interfaces;
using Xunit;

namespace BullMQ.Net.Tests.Scenarios;

[Collection(RedisCollection.Name)]
public sealed class Scenario08_RemoveOnCompleteTests
{
    private readonly RedisFixture _redis;

    public Scenario08_RemoveOnCompleteTests(RedisFixture redis)
    {
        _redis = redis;
    }

    [Fact]
    public async Task WhenRemoveOnComplete_JobHashDeleted()
    {
        await using var harness = _redis.CreateHarness();
        var queue = _redis.TestQueue;
        await harness.CleanupQueueAsync(queue);

        var publisher = new Publisher<IUserCreated>(harness.Store);
        var consumer = new Consumer<IUserCreated>(harness.Store);

        var handled = 0;
        using var cts = new CancellationTokenSource();

        var consumerTask = Task.Run(() => consumer.StartAsync(queue, new TestHandler<IUserCreated>((_, __, ___) =>
        {
            Interlocked.Increment(ref handled);
            return Task.CompletedTask;
        }), cts.Token));

        var id = await publisher.PublishAsync(queue, new UserCreated { UserId = "u8", Email = "e8@x.com" }, new TestConsumerConfig { RemoveOnComplete = true }.ToPublishOptions());

        // Wait until the job is processed and removed, then stop the consumer loop.
        var until = System.DateTimeOffset.UtcNow + System.TimeSpan.FromSeconds(2);
        while (System.DateTimeOffset.UtcNow < until)
        {
            var job = await harness.Store.GetJobAsync(queue, id);
            if (job is null)
            {
                break;
            }

            await Task.Delay(System.TimeSpan.FromMilliseconds(50));
        }

        cts.Cancel();
        try { await consumerTask; } catch { }

        var finalJob = await harness.Store.GetJobAsync(queue, id);
        Assert.Equal(1, handled);
        Assert.Null(finalJob);
    }
}

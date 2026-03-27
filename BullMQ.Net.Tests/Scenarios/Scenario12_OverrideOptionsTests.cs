using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Tests.Helpers;
using BullMQ.Net.Tests.Interfaces;
using Xunit;

namespace BullMQ.Net.Tests.Scenarios;

[Collection(RedisCollection.Name)]
public sealed class Scenario12_OverrideOptionsTests
{
    private readonly RedisFixture _redis;

    public Scenario12_OverrideOptionsTests(RedisFixture redis)
    {
        _redis = redis;
    }

    [Fact]
    public async Task PublishOptionsOverrideDefaults()
    {
        await using var harness = _redis.CreateHarness();
        var queue = _redis.TestQueue;
        await harness.CleanupQueueAsync(queue);

        var publisher = new Publisher<IUserCreated>(harness.Store);

        var id = await publisher.PublishAsync(
            queue,
            new UserCreated { UserId = "u12", Email = "e12@x.com" },
            new TestConsumerConfig { Attempts = 7, Delay = 123, RemoveOnComplete = true, RemoveOnFail = true }.ToPublishOptions());

        var job = await harness.Store.GetJobAsync(queue, id);
        Assert.NotNull(job);
        Assert.Equal(7, job!.Attempts);
        Assert.Equal(123, job.Delay);
        Assert.True(job.RemoveOnComplete);
        Assert.True(job.RemoveOnFail);
    }
}

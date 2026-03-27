using System.Threading.Tasks;
using BullMQ.Net.Tests.Helpers;
using BullMQ.Net.Tests.Interfaces;
using Xunit;

namespace BullMQ.Net.Tests.Scenarios;

[Collection(RedisCollection.Name)]
public sealed class Scenario10_PersistenceTests
{
    private readonly RedisFixture _redis;

    public Scenario10_PersistenceTests(RedisFixture redis)
    {
        _redis = redis;
    }

    [Fact]
    public async Task PublishedJobsRemainUntilProcessed_NoUnexpectedDeletion()
    {
        await using var harness = _redis.CreateHarness();
        var queue = _redis.TestQueue;
        await harness.CleanupQueueAsync(queue);

        var publisher = new Publisher<IUserCreated>(harness.Store);

        var id1 = await publisher.PublishAsync(queue, new UserCreated { UserId = "u10a", Email = "a@x.com" });
        var id2 = await publisher.PublishAsync(queue, new UserCreated { UserId = "u10b", Email = "b@x.com" });

        var j1 = await harness.Store.GetJobAsync(queue, id1);
        var j2 = await harness.Store.GetJobAsync(queue, id2);

        Assert.NotNull(j1);
        Assert.NotNull(j2);
    }
}

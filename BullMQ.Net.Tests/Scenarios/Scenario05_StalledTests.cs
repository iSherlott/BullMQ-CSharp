using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Tests.Helpers;
using BullMQ.Net.Tests.Interfaces;
using Xunit;

namespace BullMQ.Net.Tests.Scenarios;

[Collection(RedisCollection.Name)]
public sealed class Scenario05_StalledTests
{
    private readonly RedisFixture _redis;

    public Scenario05_StalledTests(RedisFixture redis)
    {
        _redis = redis;
    }

    [Fact]
    public async Task StalledJob_IsRecovered_BackToWait()
    {
        await using var harness = _redis.CreateHarness();
        var queue = _redis.TestQueue;
        await harness.CleanupQueueAsync(queue);

        var publisher = new Publisher<IUserCreated>(harness.Store);

        var id = await publisher.PublishAsync(queue, new UserCreated { UserId = "u5", Email = "e5@x.com" });

        // Move to active but do not complete.
        using var ct = new CancellationTokenSource();
        var (jobId, job) = await harness.Store.ConsumeMoveToActiveAsync(queue, System.TimeSpan.FromSeconds(1), ct.Token);
        Assert.Equal(id, jobId);
        Assert.NotNull(job);

        // Force processedOn old so it is considered stalled.
        var db = typeof(BullMQ.Net.Redis.RedisStore)
            .GetField("_db", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
            .GetValue(harness.Store) as StackExchange.Redis.IDatabase;
        Assert.NotNull(db);

        var keys = new BullMQ.Net.State.RedisKeys(harness.Options.Redis.KeyPrefix, queue);
        await db!.HashSetAsync(keys.Job(id), new StackExchange.Redis.HashEntry[] { new("processedOn", 1) });

        var recovered = await harness.Store.RecoverStalledAsync(queue, stallTimeout: System.TimeSpan.FromMilliseconds(10), maxToRecover: 10, CancellationToken.None);
        Assert.Equal(1, recovered);

        // It should be consumable again.
        var (jobId2, _) = await harness.Store.ConsumeMoveToActiveAsync(queue, System.TimeSpan.FromSeconds(1), CancellationToken.None);
        Assert.Equal(id, jobId2);
    }
}

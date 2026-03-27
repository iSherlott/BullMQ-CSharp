using System;
using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Tests.Helpers;
using BullMQ.Net.Tests.Interfaces;
using Xunit;

namespace BullMQ.Net.Tests.Scenarios;

[Collection(RedisCollection.Name)]
public sealed class Scenario09_RemoveOnFailTests
{
    private readonly RedisFixture _redis;

    public Scenario09_RemoveOnFailTests(RedisFixture redis)
    {
        _redis = redis;
    }

    [Fact]
    public async Task WhenRemoveOnFail_JobHashDeletedAfterPermanentFail()
    {
        await using var harness = _redis.CreateHarness();
        var queue = _redis.TestQueue;
        await harness.CleanupQueueAsync(queue);

        var publisher = new Publisher<IUserCreated>(harness.Store);
        var consumer = new Consumer<IUserCreated>(harness.Store);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));

        var consumerTask = Task.Run(() => consumer.StartAsync(queue, new TestHandler<IUserCreated>((_, __, ___) =>
        {
            throw new InvalidOperationException("fail");
        }), cts.Token));

        var id = await publisher.PublishAsync(queue, new UserCreated { UserId = "u9", Email = "e9@x.com" }, new TestConsumerConfig { Attempts = 1, RemoveOnFail = true }.ToPublishOptions());

        try { await consumerTask; } catch { }

        var job = await harness.Store.GetJobAsync(queue, id);
        Assert.Null(job);
    }
}

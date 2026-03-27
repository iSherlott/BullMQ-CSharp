using System;
using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Tests.Helpers;
using BullMQ.Net.Tests.Interfaces;
using Xunit;

namespace BullMQ.Net.Tests.Scenarios;

[Collection(RedisCollection.Name)]
public sealed class Scenario03_FailedTests
{
    private readonly RedisFixture _redis;

    public Scenario03_FailedTests(RedisFixture redis)
    {
        _redis = redis;
    }

    [Fact]
    public async Task WhenExceedsAttempts_GoesToFailed_AndFailedReasonSaved()
    {
        await using var harness = _redis.CreateHarness();
        var queue = _redis.TestQueue;
        await harness.CleanupQueueAsync(queue);

        var publisher = new Publisher<IUserCreated>(harness.Store);
        var consumer = new Consumer<IUserCreated>(harness.Store);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(3));

        var consumerTask = Task.Run(() => consumer.StartAsync(queue, new TestHandler<IUserCreated>((_, __, ___) =>
        {
            throw new InvalidOperationException("nope");
        }), cts.Token));

        var publishOptions = new TestConsumerConfig { Attempts = 1 }.ToPublishOptions();
        var id = await publisher.PublishAsync(queue, new UserCreated { UserId = "u3", Email = "e3@x.com" }, publishOptions);

        try { await consumerTask; } catch { }

        var job = await harness.Store.GetJobAsync(queue, id);
        Assert.NotNull(job);
        Assert.Equal(1, job!.AttemptsMade);
        Assert.Equal("nope", job.FailedReason);
    }
}

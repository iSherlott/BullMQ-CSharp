using System;
using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Tests.Helpers;
using BullMQ.Net.Tests.Interfaces;
using Xunit;

namespace BullMQ.Net.Tests.Scenarios;

[Collection(RedisCollection.Name)]
public sealed class Scenario02_RetryTests
{
    private readonly RedisFixture _redis;

    public Scenario02_RetryTests(RedisFixture redis)
    {
        _redis = redis;
    }

    [Fact]
    public async Task WhenHandlerFails_ThenRetriesUntilSuccess()
    {
        await using var harness = _redis.CreateHarness();
        var queue = _redis.TestQueue;
        await harness.CleanupQueueAsync(queue);

        var publisher = new Publisher<IUserCreated>(harness.Store);
        var consumer = new Consumer<IUserCreated>(harness.Store);

        using var cts = new CancellationTokenSource();

        var attempts = 0;
        var succeeded = 0;

        var consumerTask = Task.Run(() => consumer.StartAsync(queue, new TestHandler<IUserCreated>((_, __, ___) =>
        {
            var n = Interlocked.Increment(ref attempts);
            if (n < 2) throw new InvalidOperationException("boom");
            Interlocked.Increment(ref succeeded);
            return Task.CompletedTask;
        }), cts.Token));

        var publishOptions = new TestConsumerConfig { Attempts = 3 }.ToPublishOptions();
        var id = await publisher.PublishAsync(queue, new UserCreated { UserId = "u2", Email = "e2@x.com" }, publishOptions);

        // Wait until the job completes successfully, then stop the consumer loop.
        var until = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(3);
        while (DateTimeOffset.UtcNow < until)
        {
            var j = await harness.Store.GetJobAsync(queue, id);
            if (j is not null && j.FinishedOn > 0 && string.Equals(j.FailedReason, "", StringComparison.Ordinal))
            {
                break;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50));
        }

        cts.Cancel();
        try { await consumerTask; } catch { }

        var job = await harness.Store.GetJobAsync(queue, id);
        Assert.NotNull(job);
        Assert.Equal(1, succeeded);
        // attemptsMade counts failures that occurred before the successful attempt.
        Assert.Equal(1, job!.AttemptsMade);
        Assert.Equal("", job.FailedReason);
    }
}

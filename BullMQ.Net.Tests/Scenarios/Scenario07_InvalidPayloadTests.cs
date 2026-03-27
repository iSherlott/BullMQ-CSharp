using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Tests.Helpers;
using BullMQ.Net.Tests.Interfaces;
using Xunit;

namespace BullMQ.Net.Tests.Scenarios;

[Collection(RedisCollection.Name)]
public sealed class Scenario07_InvalidPayloadTests
{
    private readonly RedisFixture _redis;

    public Scenario07_InvalidPayloadTests(RedisFixture redis)
    {
        _redis = redis;
    }

    [Fact]
    public async Task InvalidJsonPayload_GoesToFailed()
    {
        await using var harness = _redis.CreateHarness();
        var queue = _redis.TestQueue;
        await harness.CleanupQueueAsync(queue);

        // Publish directly via store with invalid JSON but correct name.
        var id = await harness.Store.PublishAsync(queue, nameof(IUserCreated), "{invalid-json", overrideOptions: null, CancellationToken.None);

        var consumer = new Consumer<IUserCreated>(harness.Store);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));

        var consumerTask = Task.Run(() => consumer.StartAsync(queue, new TestHandler<IUserCreated>((_, __, ___) => Task.CompletedTask), cts.Token));
        try { await consumerTask; } catch { }

        var job = await harness.Store.GetJobAsync(queue, id);
        Assert.NotNull(job);
        Assert.NotEqual("", job!.FailedReason);
    }
}

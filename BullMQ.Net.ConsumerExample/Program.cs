using BullMQ.Net;
using BullMQ.Net.Core;
using BullMQ.Net.Interfaces;
using BullMQ.Net.Models;

namespace BullMQ.Net.ConsumerExample;

public interface IUserCreated
{
	string UserId { get; }
	string Email { get; }
}

public sealed class UserCreated : IUserCreated
{
	public required string UserId { get; init; }
	public required string Email { get; init; }
}

public sealed class UserCreatedHandler : IJobHandler<IUserCreated>
{
	public Task HandleAsync(IUserCreated payload, JobContext context, CancellationToken ct)
	{
		if (string.IsNullOrWhiteSpace(payload.Email))
		{
			throw new InvalidOperationException("Email is required");
		}

		Console.WriteLine($"Handling job {context.JobId}: user={payload.UserId} email={payload.Email}");
		return Task.CompletedTask;
	}
}

internal static class Program
{
	private static async Task Main()
	{
		var queue = Environment.GetEnvironmentVariable("BULLMQ_TEST_QUEUE");
		if (string.IsNullOrWhiteSpace(queue))
		{
			queue = "BULLMQ_TEST_QUEUE";
		}

		var options = BullMqConfiguration.LoadFromAppSettings();
		var store = new BullMQ.Net.Redis.RedisStore(options);
		var consumer = new Consumer<IUserCreated>(store);
		var scheduler = new BullMqScheduler(store);
		var handler = new UserCreatedHandler();

		using var cts = new CancellationTokenSource();
		Console.CancelKeyPress += (_, e) =>
		{
			e.Cancel = true;
			cts.Cancel();
		};

		Console.WriteLine($"[consumer] Listening on queue '{queue}'. Press Ctrl+C to stop.");

		var schedulerTask = scheduler.RunAsync(
			queue: queue,
			promoteInterval: TimeSpan.FromSeconds(1),
			stallInterval: TimeSpan.FromSeconds(2),
			stallTimeout: TimeSpan.FromSeconds(10),
			ct: cts.Token);

		var consumerTask = consumer.StartAsync(queue, handler, cts.Token);
		try
		{
			await Task.WhenAll(consumerTask, schedulerTask);
		}
		catch (OperationCanceledException)
		{
			// Graceful shutdown.
		}
	}
}

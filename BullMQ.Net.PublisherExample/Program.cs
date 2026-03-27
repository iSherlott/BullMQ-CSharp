using BullMQ.Net;
using BullMQ.Net.Core;

namespace BullMQ.Net.PublisherExample;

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
		var publisher = new Publisher<IUserCreated>(options);

		var id = await publisher.PublishAsync(queue, new UserCreated
		{
			UserId = Guid.NewGuid().ToString("N"),
			Email = "user@example.com",
		});

		Console.WriteLine($"[publisher] Published job id: {id} (queue '{queue}')");
	}
}

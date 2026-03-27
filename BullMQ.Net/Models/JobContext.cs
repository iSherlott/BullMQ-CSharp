using System;

namespace BullMQ.Net.Models;

public sealed class JobContext
{
    public required string Queue { get; init; }
    public required string JobId { get; init; }
    public required string JobName { get; init; }
    public required DateTimeOffset EnqueuedAt { get; init; }
}

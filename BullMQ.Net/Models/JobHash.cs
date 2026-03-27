using System;

namespace BullMQ.Net.Models;

public sealed class JobHash
{
    public required string Id { get; init; }
    public required string Name { get; init; }
    public required string Data { get; init; }

    public int AttemptsMade { get; set; }
    public int Attempts { get; set; }
    public int Delay { get; set; }
    public long Timestamp { get; set; }
    public long ProcessedOn { get; set; }
    public long FinishedOn { get; set; }
    public string FailedReason { get; set; } = "";

    public bool RemoveOnComplete { get; set; }
    public bool RemoveOnFail { get; set; }

    public static string GetNameForPayloadType(Type interfaceType) => interfaceType.Name;
}

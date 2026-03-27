using BullMQ.Net.Models;

namespace BullMQ.Net.Tests.Helpers;

public sealed class TestConsumerConfig
{
    public int? Attempts { get; set; }
    public int? Delay { get; set; }
    public bool? RemoveOnComplete { get; set; }
    public bool? RemoveOnFail { get; set; }

    public PublishOptions ToPublishOptions() => new()
    {
        Attempts = Attempts,
        Delay = Delay,
        RemoveOnComplete = RemoveOnComplete,
        RemoveOnFail = RemoveOnFail,
    };
}

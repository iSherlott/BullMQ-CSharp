namespace BullMQ.Net.Models;

public sealed class PublishOptions
{
    public int? Attempts { get; set; }
    public int? Delay { get; set; } // ms
    public bool? RemoveOnComplete { get; set; }
    public bool? RemoveOnFail { get; set; }
}

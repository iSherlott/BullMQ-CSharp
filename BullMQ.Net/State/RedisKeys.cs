namespace BullMQ.Net.State;

public sealed class RedisKeys
{
    private readonly string _prefix;
    private readonly string _queue;

    public RedisKeys(string prefix, string queue)
    {
        _prefix = prefix;
        _queue = queue;
    }

    public string Wait => $"{_prefix}:{_queue}:wait";
    public string Active => $"{_prefix}:{_queue}:active";
    public string Delayed => $"{_prefix}:{_queue}:delayed";
    public string Completed => $"{_prefix}:{_queue}:completed";
    public string Failed => $"{_prefix}:{_queue}:failed";

    public string Id => $"{_prefix}:{_queue}:id";

    public string Job(string jobId) => $"{_prefix}:{_queue}:{jobId}";
}

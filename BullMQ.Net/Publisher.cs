using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Core;
using BullMQ.Net.Models;
using BullMQ.Net.Redis;
using BullMQ.Net.Utils;

namespace BullMQ.Net;

public sealed class Publisher<T>
{
    public const string DefaultJobName = "default";

    private readonly RedisStore _store;

    public Publisher(BullMqOptions options)
    {
        if (!typeof(T).IsInterface)
        {
            throw new ArgumentException("T must be an interface", nameof(T));
        }

        _store = new RedisStore(options);
    }

    public Publisher(RedisStore store)
    {
        if (!typeof(T).IsInterface)
        {
            throw new ArgumentException("T must be an interface", nameof(T));
        }

        _store = store;
    }

    public Task<string> PublishAsync(string queue, T payload, PublishOptions? options = null, CancellationToken ct = default)
    {
        return PublishAsync(queue, payload, name: null, options: options, ct: ct);
    }

    public Task<string> PublishAsync(string queue, T payload, string? name, PublishOptions? options = null, CancellationToken ct = default)
    {
        if (payload is null) throw new ArgumentNullException(nameof(payload));
        if (string.IsNullOrWhiteSpace(queue)) throw new ArgumentException("Queue is required", nameof(queue));

        // Enforce interface payload at runtime.
        if (payload is not T)
        {
            throw new ArgumentException("Payload does not match expected interface type", nameof(payload));
        }

        var resolvedName = string.IsNullOrWhiteSpace(name) ? DefaultJobName : name;
        var json = JsonSerializer.Serialize(payload, Json.Options);
        return _store.PublishAsync(queue, resolvedName, json, options, ct);
    }
}

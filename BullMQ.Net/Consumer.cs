using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Core;
using BullMQ.Net.Interfaces;
using BullMQ.Net.Models;
using BullMQ.Net.Redis;
using BullMQ.Net.Utils;

namespace BullMQ.Net;

public sealed class Consumer<T>
{
    private readonly RedisStore _store;

    public Consumer(BullMqOptions options)
    {
        if (!typeof(T).IsInterface)
        {
            throw new ArgumentException("T must be an interface", nameof(T));
        }

        _store = new RedisStore(options);
    }

    public Consumer(RedisStore store)
    {
        if (!typeof(T).IsInterface)
        {
            throw new ArgumentException("T must be an interface", nameof(T));
        }

        _store = store;
    }

    public async Task StartAsync(string queue, IJobHandler<T> handler, CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(queue)) throw new ArgumentException("Queue is required", nameof(queue));
        if (handler is null) throw new ArgumentNullException(nameof(handler));

        while (!ct.IsCancellationRequested)
        {
            var (jobId, job) = await _store.ConsumeMoveToActiveAsync(queue, TimeSpan.FromSeconds(1), ct).ConfigureAwait(false);
            if (jobId is null)
            {
                continue;
            }

            if (job is null)
            {
                // Keep it active; do not lose jobs.
                continue;
            }

            try
            {
                // Job name defaults to Publisher<T>.DefaultJobName. Only enforce name matching when a non-default name is used.
                if (!string.Equals(job.Name, Publisher<T>.DefaultJobName, StringComparison.Ordinal) &&
                    !string.Equals(job.Name, typeof(T).Name, StringComparison.Ordinal))
                {
                    throw new InvalidOperationException($"Unexpected job name '{job.Name}' for consumer '{typeof(T).Name}'");
                }

                var payloadType = PayloadTypeResolver.ResolveConcretePayloadType(typeof(T));
                var payloadObj = JsonSerializer.Deserialize(job.Data, payloadType, Json.Options);
                if (payloadObj is not T payload)
                {
                    throw new JsonException($"Payload could not be deserialized as '{typeof(T).Name}'");
                }

                var ctx = new JobContext
                {
                    Queue = queue,
                    JobId = job.Id,
                    JobName = job.Name,
                    EnqueuedAt = DateTimeOffset.FromUnixTimeMilliseconds(job.Timestamp),
                };

                await handler.HandleAsync(payload, ctx, ct).ConfigureAwait(false);
                await _store.CompleteAsync(queue, job.Id, ct).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                await _store.FailAsync(queue, job.Id, ex.Message, ct).ConfigureAwait(false);
            }
        }
    }
}

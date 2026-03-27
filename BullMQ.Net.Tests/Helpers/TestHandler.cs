using System;
using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Interfaces;
using BullMQ.Net.Models;

namespace BullMQ.Net.Tests.Helpers;

internal sealed class TestHandler<T> : IJobHandler<T>
{
    private readonly Func<T, JobContext, CancellationToken, Task> _fn;

    public TestHandler(Func<T, JobContext, CancellationToken, Task> fn)
    {
        _fn = fn;
    }

    public Task HandleAsync(T payload, JobContext context, CancellationToken ct) => _fn(payload, context, ct);
}

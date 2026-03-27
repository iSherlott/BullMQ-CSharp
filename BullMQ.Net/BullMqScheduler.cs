using System;
using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Redis;

namespace BullMQ.Net;

public sealed class BullMqScheduler
{
    private readonly RedisStore _store;

    public BullMqScheduler(RedisStore store)
    {
        _store = store;
    }

    public async Task RunAsync(string queue, TimeSpan promoteInterval, TimeSpan stallInterval, TimeSpan stallTimeout, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await _store.PromoteDueDelayedAsync(queue, maxToPromote: 100, ct).ConfigureAwait(false);
                await _store.RecoverStalledAsync(queue, stallTimeout, maxToRecover: 100, ct).ConfigureAwait(false);
            }
            catch
            {
                // Scheduler should not crash; next loop will retry.
            }

            var wait = promoteInterval < stallInterval ? promoteInterval : stallInterval;
            if (wait <= TimeSpan.Zero) wait = TimeSpan.FromSeconds(1);
            await Task.Delay(wait, ct).ConfigureAwait(false);
        }
    }
}

using System;
using StackExchange.Redis;

namespace BullMQ.Net.Redis;

internal static class RedisCapabilityDetector
{
    internal sealed record Capabilities(
        bool SupportsEval,
        bool SupportsBlmove,
        bool DegradedMode);

    internal static Capabilities Detect(IDatabase db)
    {
        var supportsEval = false;
        var supportsBlmove = false;

        try
        {
            _ = db.ScriptEvaluate("return 1");
            supportsEval = true;
        }
        catch
        {
            supportsEval = false;
        }

        try
        {
            // Use a tiny timeout so the probe does not block the connection.
            // When supported, Redis returns null quickly because the source list doesn't exist.
            _ = db.Execute("BLMOVE", "__bullmq_probe_src__", "__bullmq_probe_dst__", "RIGHT", "LEFT", 0.001);
            supportsBlmove = true;
        }
        catch
        {
            supportsBlmove = false;
        }

        // Degraded mode is defined as: cannot rely on scripts nor advanced commands.
        var degraded = !supportsEval;

        return new Capabilities(supportsEval, supportsBlmove, degraded);
    }

    internal static void WarnIfDegraded(Capabilities caps)
    {
        if (caps.DegradedMode)
        {
            Console.Error.WriteLine("[BullMQ.Net] Running in degraded Bull compatibility mode due to Redis limitations");
        }
    }
}

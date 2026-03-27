using System;
using System.Collections.Concurrent;
using System.Linq;

namespace BullMQ.Net.Utils;

internal static class PayloadTypeResolver
{
    private static readonly ConcurrentDictionary<Type, Type> Cache = new();

    internal static Type ResolveConcretePayloadType(Type interfaceType)
    {
        if (!interfaceType.IsInterface)
        {
            return interfaceType;
        }

        return Cache.GetOrAdd(interfaceType, ResolveUncached);
    }

    private static Type ResolveUncached(Type interfaceType)
    {
        var candidates = AppDomain.CurrentDomain
            .GetAssemblies()
            .SelectMany(a =>
            {
                try { return a.GetTypes(); }
                catch { return Array.Empty<Type>(); }
            })
            .Where(t => t is { IsClass: true, IsAbstract: false } && interfaceType.IsAssignableFrom(t))
            .ToList();

        if (candidates.Count == 1)
        {
            return candidates[0];
        }

        if (candidates.Count == 0)
        {
            throw new InvalidOperationException(
                $"No concrete payload type found for interface '{interfaceType.FullName}'. " +
                "Ensure a class implementing the interface is loaded in the AppDomain.");
        }

        var names = string.Join(", ", candidates.Select(t => t.FullName));
        throw new InvalidOperationException(
            $"Multiple concrete payload types found for interface '{interfaceType.FullName}': {names}. " +
            "Provide a single implementation or customize payload resolution.");
    }
}

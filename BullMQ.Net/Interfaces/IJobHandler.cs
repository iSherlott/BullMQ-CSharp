using System.Threading;
using System.Threading.Tasks;
using BullMQ.Net.Models;

namespace BullMQ.Net.Interfaces;

public interface IJobHandler<T>
{
    Task HandleAsync(T payload, JobContext context, CancellationToken ct);
}

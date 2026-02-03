using System.Collections.Concurrent;

namespace ExportCoordinator;

public sealed class ExportCoordinator
{
    private readonly ConcurrentDictionary<string, ExportRuntime> _runtimes = new();

    public async Task<bool> TryTriggerAsync(
        string exportId,
        int chunkIndex,
        int maxChunk,
        Func<CancellationToken, Task> actionTask,
        CancellationToken ct)
    {
        var runtime = _runtimes.GetOrAdd(exportId, _ => new ExportRuntime());

        // ===== WAIT UNTIL TURN =====
        while (true)
        {
            ct.ThrowIfCancellationRequested();

            TaskCompletionSource<bool>? waiter = null;

            lock (runtime.Sync)
            {
                if (runtime.CurrentIndex == chunkIndex)
                {
                    break;
                }
                waiter = runtime.Signal;
            }

            await waiter!.Task.WaitAsync(ct);
        }

        // ===== EXECUTE (NO LOCK) =====
        await actionTask(ct);

        // ===== COMMIT & WAKE NEXT =====
        lock (runtime.Sync)
        {
            runtime.CurrentIndex++;

            var oldSignal = runtime.Signal;
            runtime.Signal = new TaskCompletionSource<bool>(
                TaskCreationOptions.RunContinuationsAsynchronously);

            oldSignal.TrySetResult(true);

            if (runtime.CurrentIndex >= maxChunk)
            {
                _runtimes.TryRemove(exportId, out _);
            }
        }

        return true;
    }
    internal sealed class ExportRuntime
    {
        public object Sync { get; } = new object();

        public int CurrentIndex { get; set; } = 0;

        public TaskCompletionSource<bool> Signal { get; set; }
            = new TaskCompletionSource<bool>(
                TaskCreationOptions.RunContinuationsAsynchronously);
    }

}

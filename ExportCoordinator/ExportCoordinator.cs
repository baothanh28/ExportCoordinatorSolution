using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;

namespace ExportCoordinator;

public class ExportCoordinator
{
    private class ExportState
    {
        public int CurrentIndex;
        public TaskCompletionSource<bool> Signal =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private readonly ConcurrentDictionary<string, ExportState> _states = new();
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _locks = new();

    public async Task<bool> TryTriggerAsync(
        string exportId,
        int chunkIndex,
        int maxChunk,
        Func<CancellationToken, Task> actionTask,
        CancellationToken ct)
    {
        var state = _states.GetOrAdd(exportId, _ => new ExportState());
        var semaphore = _locks.GetOrAdd(exportId, _ => new SemaphoreSlim(1, 1));

        while (true)
        {
            if (ct.IsCancellationRequested)
                return false;

            Task waitTask;

            await semaphore.WaitAsync(ct);
            try
            {
                if (state.CurrentIndex == chunkIndex)
                    break;

                waitTask = state.Signal.Task;
            }
            finally
            {
                semaphore.Release();
            }

            await waitTask.WaitAsync(ct);
        }

        await actionTask(ct);

        await semaphore.WaitAsync(ct);
        try
        {
            state.CurrentIndex++;

            var oldSignal = state.Signal;
            state.Signal = new TaskCompletionSource<bool>(
                TaskCreationOptions.RunContinuationsAsynchronously);

            oldSignal.TrySetResult(true);

            if (state.CurrentIndex == maxChunk)
            {
                _states.TryRemove(exportId, out _);
                if (_locks.TryRemove(exportId, out var sem))
                    sem.Dispose();
            }
        }
        finally
        {
            semaphore.Release();
        }

        return true;
    }
}
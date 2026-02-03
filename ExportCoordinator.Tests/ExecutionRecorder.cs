using System.Collections.Generic;

namespace ExportCoordinator.Tests;

class ExecutionRecorder
{
    private readonly List<int> _executed = new();
    private readonly object _lock = new();

    public void Record(int chunk)
    {
        lock (_lock)
        {
            _executed.Add(chunk);
        }
    }

    public IReadOnlyList<int> Executed => _executed;
}
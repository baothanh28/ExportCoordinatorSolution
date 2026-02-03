using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace ExportCoordinator.Tests;

public class ExportCoordinatorTests
{
    [Fact]
    public async Task Chunk0_Should_Run_Immediately()
    {
        var coordinator = new ExportCoordinator();
        var recorder = new ExecutionRecorder();

        var result = await coordinator.TryTriggerAsync(
            "exp1",
            0,
            3,
            _ =>
            {
                recorder.Record(0);
                return Task.CompletedTask;
            },
            CancellationToken.None);

        Assert.True(result);
        Assert.Equal(new[] { 0 }, recorder.Executed);
    }

    [Fact]
    public async Task Chunk1_Should_Wait_Until_Chunk0()
    {
        var coordinator = new ExportCoordinator();
        var recorder = new ExecutionRecorder();

        var t1 = coordinator.TryTriggerAsync(
            "exp2",
            1,
            3,
            _ =>
            {
                recorder.Record(1);
                return Task.CompletedTask;
            },
            CancellationToken.None);

        await Task.Delay(100);
        Assert.Empty(recorder.Executed);

        await coordinator.TryTriggerAsync(
            "exp2",
            0,
            3,
            _ =>
            {
                recorder.Record(0);
                return Task.CompletedTask;
            },
            CancellationToken.None);

        await t1;

        Assert.Equal(new[] { 0, 1 }, recorder.Executed);
    }

    [Fact]
    public async Task Parallel_Chunks_Should_Execute_In_Order()
    {
        var coordinator = new ExportCoordinator();
        var recorder = new ExecutionRecorder();

        var tasks = new[]
        {
            coordinator.TryTriggerAsync("exp3", 2, 3, _ =>
            {
                recorder.Record(2);
                return Task.CompletedTask;
            }, CancellationToken.None),

            coordinator.TryTriggerAsync("exp3", 0, 3, _ =>
            {
                recorder.Record(0);
                return Task.CompletedTask;
            }, CancellationToken.None),

            coordinator.TryTriggerAsync("exp3", 1, 3, _ =>
            {
                recorder.Record(1);
                return Task.CompletedTask;
            }, CancellationToken.None)
        };

        await Task.WhenAll(tasks);

        Assert.Equal(new[] { 0, 1, 2 }, recorder.Executed);
    }

    [Fact]
    public async Task Should_Cancel_While_Waiting()
    {
        var coordinator = new ExportCoordinator();
        using var cts = new CancellationTokenSource(100);

        var result = await coordinator.TryTriggerAsync(
            "exp4",
            1,
            2,
            _ => Task.CompletedTask,
            cts.Token);

        Assert.False(result);
    }
}

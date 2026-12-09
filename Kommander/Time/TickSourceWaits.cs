namespace Kommander.Time;

/// <summary>
/// Bounds a task by a timeout that <see cref="IMonotonicTickSource"/> measures, with the same
/// contract as <see cref="Task.WaitAsync(TimeSpan, CancellationToken)"/>: the task's own result or
/// exception when it finishes first, <see cref="TimeoutException"/> when the timeout passes first,
/// and <see cref="OperationCanceledException"/> when the caller's token fires first.
///
/// <para><b>Two paths, one contract.</b> On <see cref="SystemMonotonicTickSource"/> the bound is
/// <c>Task.WaitAsync</c> itself. That path is the production path of every proposal, and
/// <c>WaitAsync</c> rides the shared timer queue with no extra allocation. On any other source the
/// bound is a race between the task and <see cref="IMonotonicTickSource.DelayAsync"/>. Under a
/// simulation that source is virtual, so the timeout expires only when the harness advances
/// simulated time, and never because the machine was slow.</para>
///
/// <para>The slow path cancels its delay when the task wins, so a virtual source does not keep a
/// timer for every finished wait.</para>
/// </summary>
internal static class TickSourceWaits
{
    /// <summary>Bounds <paramref name="task"/> by <paramref name="timeout"/> on <paramref name="source"/>.</summary>
    public static Task<T> WaitAsync<T>(
        this IMonotonicTickSource source,
        Task<T> task,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        if (source is SystemMonotonicTickSource || task.IsCompleted)
            return task.WaitAsync(timeout, cancellationToken);

        return RaceAsync(source, task, timeout, cancellationToken);
    }

    /// <summary>Bounds <paramref name="task"/> by <paramref name="timeout"/> on <paramref name="source"/>.</summary>
    public static Task WaitAsync(
        this IMonotonicTickSource source,
        Task task,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        if (source is SystemMonotonicTickSource || task.IsCompleted)
            return task.WaitAsync(timeout, cancellationToken);

        return RaceAsync(source, task, timeout, cancellationToken);
    }

    private static async Task<T> RaceAsync<T>(
        IMonotonicTickSource source,
        Task<T> task,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        await RaceAsync(source, (Task)task, timeout, cancellationToken).ConfigureAwait(false);
        return await task.ConfigureAwait(false);
    }

    /// <summary>
    /// Completes when <paramref name="task"/> completes, and throws when the delay or the caller's
    /// token ends the wait first. It does not observe the task's own exception: the caller awaits
    /// the task after this returns, and gets the exception there.
    /// </summary>
    private static async Task RaceAsync(
        IMonotonicTickSource source,
        Task task,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        using CancellationTokenSource delayCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        Task delay = source.DelayAsync(timeout, delayCts.Token);
        Task first = await Task.WhenAny(task, delay).ConfigureAwait(false);

        if (first == task || task.IsCompleted)
        {
            await delayCts.CancelAsync().ConfigureAwait(false);
            await task.ConfigureAwait(false);
            return;
        }

        cancellationToken.ThrowIfCancellationRequested();
        throw new TimeoutException();
    }
}

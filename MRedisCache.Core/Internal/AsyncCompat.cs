using System;
using System.Threading;
using System.Threading.Tasks;

namespace MRedisCache.Internal
{
    /// <summary>
    /// netstandard2.1 没有 Task.WaitAsync，这里用 WhenAny 实现带超时的等待。
    /// 超时后原任务仍会继续执行，本类只负责观察其异常，避免 UnobservedTaskException。
    /// </summary>
    internal static class AsyncCompat
    {
        /// <summary>等待带返回值的 Task，超时抛 TimeoutException；原任务继续执行并观察其异常。</summary>
        public static async Task<T> WaitAsync<T>(Task<T> task, int timeoutMs, CancellationToken cancellationToken)
        {
            if (task.IsCompleted)
            {
                return await task.ConfigureAwait(false);
            }

            if (timeoutMs <= 0)
            {
                return await task.ConfigureAwait(false);
            }

            var delay = Task.Delay(timeoutMs, cancellationToken);
            var completed = await Task.WhenAny(task, delay).ConfigureAwait(false);
            if (completed != task)
            {
                ObserveFault(task);
                cancellationToken.ThrowIfCancellationRequested();
                throw new TimeoutException("Cache operation timed out after " + timeoutMs + "ms.");
            }

            return await task.ConfigureAwait(false);
        }

        /// <summary>等待无返回值 Task，超时抛 TimeoutException。</summary>
        public static async Task WaitAsync(Task task, int timeoutMs, CancellationToken cancellationToken)
        {
            if (task.IsCompleted)
            {
                await task.ConfigureAwait(false);
                return;
            }

            if (timeoutMs <= 0)
            {
                await task.ConfigureAwait(false);
                return;
            }

            var delay = Task.Delay(timeoutMs, cancellationToken);
            var completed = await Task.WhenAny(task, delay).ConfigureAwait(false);
            if (completed != task)
            {
                ObserveFault(task);
                cancellationToken.ThrowIfCancellationRequested();
                throw new TimeoutException("Cache operation timed out after " + timeoutMs + "ms.");
            }

            await task.ConfigureAwait(false);
        }

        /// <summary>
        /// 观察超时后原任务的异常，避免 TaskScheduler.UnobservedTaskException。
        /// 仅在被判定超时/取消时调用；正常完成的任务由 await 传播异常。
        /// </summary>
        private static void ObserveFault(Task task)
        {
            task.ContinueWith(
                static t => { _ = t.Exception; },
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }
    }
}

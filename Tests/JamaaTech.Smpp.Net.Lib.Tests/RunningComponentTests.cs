using System;
using System.Threading;
using System.Threading.Tasks;
using JamaaTech.Smpp.Net.Lib.Util;
using Xunit;

namespace JamaaTech.Smpp.Net.Lib.Tests
{
    public class TestRunningComponent : RunningComponent
    {
        private int _runCount = 0;
        private bool _shouldThrow = false;
        private readonly ManualResetEventSlim _runStarted = new ManualResetEventSlim(false);

        public int RunCount => Volatile.Read(ref _runCount);
        public ManualResetEventSlim RunStarted => _runStarted;

        public void SetShouldThrow(bool shouldThrow)
        {
            _shouldThrow = shouldThrow;
        }

        protected override void RunNow()
        {
            _runStarted.Set();
            Interlocked.Increment(ref _runCount);

            if (_shouldThrow)
            {
                throw new InvalidOperationException("Test exception");
            }

            // Simulate some work
            while (CanContinue())
            {
                Thread.Sleep(10);
            }
        }

        public new bool CanContinue()
        {
            return base.CanContinue();
        }

        public new void StopOnNextCycle()
        {
            base.StopOnNextCycle();
        }
    }

    public class BlockingRunningComponent : RunningComponent
    {
        private int _runCount;
        public ManualResetEventSlim RunStarted { get; } = new ManualResetEventSlim(false);
        public ManualResetEventSlim ReleaseWorker { get; } = new ManualResetEventSlim(false);
        public int RunCount => Volatile.Read(ref _runCount);

        protected override void RunNow()
        {
            Interlocked.Increment(ref _runCount);
            RunStarted.Set();
            ReleaseWorker.Wait();
        }

        public void PrepareForRestart()
        {
            ReleaseWorker.Reset();
            RunStarted.Reset();
        }
    }

    public class FailingInitializationComponent : TestRunningComponent
    {
        private volatile bool _failInitialization = true;

        public void AllowInitialization() { _failInitialization = false; }

        protected override void InitializeComponent()
        {
            if (_failInitialization) { throw new InvalidOperationException("Initialization failed"); }
        }
    }

    public class RunningComponentTests
    {
        [Fact]
        public void Start_StartsComponent()
        {
            var component = new TestRunningComponent();

            component.Start();

            // Wait for component to start
            Assert.True(component.RunStarted.Wait(TimeSpan.FromSeconds(5)));
            Assert.True(component.Running);
            Assert.True(component.RunCount > 0);

            component.Stop();
        }

        [Fact]
        public void Stop_StopsComponent()
        {
            var component = new TestRunningComponent();

            component.Start();
            Assert.True(component.RunStarted.Wait(TimeSpan.FromSeconds(5)));

            component.Stop();

            Assert.False(component.Running);
        }

        [Fact]
        public async Task Stop_AllowCompleteCycle_StopsGracefully()
        {
            var component = new TestRunningComponent();

            component.Start();
            Assert.True(component.RunStarted.Wait(TimeSpan.FromSeconds(5)));

            component.Stop(true);

            Assert.True(await WaitForStoppedAsync(component));
        }

        [Fact]
        public void Stop_DisallowCompleteCycle_StopsWithTimeout()
        {
            var component = new TestRunningComponent();

            component.Start();
            Assert.True(component.RunStarted.Wait(TimeSpan.FromSeconds(5)));

            var stopwatch = System.Diagnostics.Stopwatch.StartNew();
            component.Stop(false); // Don't allow complete cycle
            stopwatch.Stop();

            // Should stop within reasonable time (not immediately due to graceful shutdown)
            Assert.True(stopwatch.ElapsedMilliseconds < 10000); // 10 seconds max
            Assert.False(component.Running);
        }

        [Fact]
        public void Start_MultipleCalls_OnlyStartsOnce()
        {
            var component = new TestRunningComponent();

            component.Start();
            component.Start();
            component.Start();

            Assert.True(component.RunStarted.Wait(TimeSpan.FromSeconds(5)));
            Assert.True(component.Running);

            component.Stop();
        }

        [Fact]
        public void Stop_MultipleCalls_OnlyStopsOnce()
        {
            var component = new TestRunningComponent();

            component.Start();
            Assert.True(component.RunStarted.Wait(TimeSpan.FromSeconds(5)));

            component.Stop();
            component.Stop();
            component.Stop();

            Assert.False(component.Running);
        }

        [Fact]
        public async Task RunNow_Exception_StopsComponent()
        {
            var component = new TestRunningComponent();
            component.SetShouldThrow(true);

            component.Start();

            Assert.True(await WaitForStoppedAsync(component));
        }

        [Fact]
        public void Running_Property_ThreadSafe()
        {
            var component = new TestRunningComponent();
            var exceptions = new System.Collections.Concurrent.ConcurrentBag<Exception>();

            // Start the component
            component.Start();
            Assert.True(component.RunStarted.Wait(TimeSpan.FromSeconds(5)));

            // Multiple threads reading the Running property
            var tasks = new Task[10];
            for (int i = 0; i < 10; i++)
            {
                tasks[i] = Task.Run(() =>
                {
                    try
                    {
                        for (int j = 0; j < 100; j++)
                        {
                            var running = component.Running;
                            // Should not throw
                        }
                    }
                    catch (Exception ex)
                    {
                        exceptions.Add(ex);
                    }
                });
            }

            Task.WaitAll(tasks);

            // Should not have any exceptions
            Assert.Empty(exceptions);

            component.Stop();
        }

        [Fact]
        public async Task StartStop_ConcurrentAccess_ThreadSafe()
        {
            var component = new TestRunningComponent();
            var exceptions = new System.Collections.Concurrent.ConcurrentBag<Exception>();

            var tasks = new Task[20];
            for (int i = 0; i < 20; i++)
            {
                int threadId = i;
                tasks[i] = Task.Run(() =>
                {
                    try
                    {
                        if (threadId % 2 == 0)
                        {
                            component.Start();
                        }
                        else
                        {
                            component.Stop();
                        }
                    }
                    catch (Exception ex)
                    {
                        exceptions.Add(ex);
                    }
                });
            }

            await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(15));

            Assert.Empty(exceptions);
            component.Stop();
            Assert.False(component.Running);
        }

        [Fact]
        public void CanContinue_ReturnsCorrectValue()
        {
            var component = new TestRunningComponent();

            // Before starting, should return true (component is not stopped)
            Assert.True(component.CanContinue());

            component.Start();
            Assert.True(component.RunStarted.Wait(TimeSpan.FromSeconds(5)));

            // While running, should return true
            Assert.True(component.CanContinue());

            component.Stop();

            // After stopping, should return false
            Assert.False(component.CanContinue());
        }

        [Fact]
        public async Task StopOnNextCycle_SetsFlag()
        {
            var component = new TestRunningComponent();

            component.Start();
            Assert.True(component.RunStarted.Wait(TimeSpan.FromSeconds(5)));

            component.StopOnNextCycle();

            Assert.True(await WaitForStoppedAsync(component));
        }

        [Fact]
        public void RepeatedStartStop_RestartsExactlyOneWorkerEachTime()
        {
            var component = new TestRunningComponent();

            for (int expectedCount = 1; expectedCount <= 5; expectedCount++)
            {
                component.RunStarted.Reset();
                component.Start();
                Assert.True(component.RunStarted.Wait(TimeSpan.FromSeconds(5)));
                Assert.True(component.Running);
                Assert.Equal(expectedCount, component.RunCount);

                component.Stop();
                Assert.False(component.Running);
            }
        }

        [Fact]
        public void InitializationFailure_CanBeCorrectedAndComponentStarted()
        {
            var component = new FailingInitializationComponent();

            Assert.Throws<InvalidOperationException>(() => component.Start());
            Assert.False(component.Running);

            component.AllowInitialization();
            component.Start();

            Assert.True(component.RunStarted.Wait(TimeSpan.FromSeconds(5)));
            Assert.Equal(1, component.RunCount);
            component.Stop();
            Assert.False(component.Running);
        }

        [Fact]
        public async Task StopTimeout_PreservesWorkerOwnershipUntilActualExit()
        {
            var component = new BlockingRunningComponent();
            try
            {
                component.Start();
                Assert.True(component.RunStarted.Wait(TimeSpan.FromSeconds(5)));

                Task stop = Task.Run(() => component.Stop());
                await stop.WaitAsync(TimeSpan.FromSeconds(8));
                Assert.True(component.Running);
                Assert.Equal(1, component.RunCount);

                component.Start();
                Assert.Equal(1, component.RunCount);

                component.ReleaseWorker.Set();
                Assert.True(await WaitForStoppedAsync(component));
                Assert.Equal(1, component.RunCount);

                component.PrepareForRestart();
                component.Start();
                Assert.True(component.RunStarted.Wait(TimeSpan.FromSeconds(5)));
                Assert.Equal(2, component.RunCount);
                component.ReleaseWorker.Set();
                component.Stop();
                Assert.False(component.Running);
            }
            finally
            {
                component.ReleaseWorker.Set();
                component.Stop();
            }
        }

        private static async Task<bool> WaitForStoppedAsync(RunningComponent component)
        {
            var stopwatch = System.Diagnostics.Stopwatch.StartNew();
            while (component.Running && stopwatch.Elapsed < TimeSpan.FromSeconds(5))
            {
                await Task.Delay(10);
            }
            return !component.Running;
        }
    }
}

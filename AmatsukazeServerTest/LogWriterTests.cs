using System.Text;
using Amatsukaze.Server;
using Xunit;

namespace AmatsukazeServerTest;

public class LogWriterTests
{
    [Fact]
    public async Task CloseWritesAllQueuedOutput()
    {
        using var directory = new TemporaryDirectory();
        var path = directory.LogPath;
        var writer = new LogWriter(path);
        Write(writer, "first\n");
        Write(writer, "second\n");

        await writer.CloseAsync(TimeSpan.FromSeconds(5));

        Assert.Equal("first\nsecond\n", File.ReadAllText(path));
        await LogWriter.RewriteAsync(path, ["formatted"], Encoding.UTF8);
        Assert.Equal(["formatted"], File.ReadAllLines(path, Encoding.UTF8));
    }

    [Fact]
    public async Task WriterCreatesTheLogParentBeforeOpeningTheLog()
    {
        using var directory = new TemporaryDirectory();
        var parent = Path.Combine(Path.GetDirectoryName(directory.LogPath)!, "new-parent");
        var path = Path.Combine(parent, "job-enc.log");
        var writer = new LogWriter(path);
        try
        {
            Write(writer, "output\n");
            await writer.CloseAsync(TimeSpan.FromSeconds(5));
            Assert.Equal("output\n", File.ReadAllText(path));
        }
        finally
        {
            File.Delete(path);
            if (Directory.Exists(parent))
            {
                Directory.Delete(parent);
            }
        }
    }

    [Theory]
    [InlineData(220)]
    [InlineData(255)]
    public async Task RewriteKeepsValidLongLogNames(int nameLength)
    {
        const string suffix = "-enc.log";
        using var directory = new TemporaryDirectory(new string('a', nameLength - suffix.Length) + suffix);
        var path = directory.LogPath;
        File.WriteAllText(path, "original");

        await LogWriter.RewriteAsync(path, ["formatted"], Encoding.UTF8);

        Assert.Equal(["formatted"], File.ReadAllLines(path, Encoding.UTF8));
        Assert.Equal([path], Directory.GetFiles(Path.GetDirectoryName(path)!));
    }

    [Fact]
    public async Task CloseRecoversFromTransientWriteFailureWithoutOverwritingEarlierBytes()
    {
        using var directory = new TemporaryDirectory();
        using var stream = new FailOnceOnSecondWrite();
        var opens = 0;
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) =>
        {
            opens++;
            stream.Position = 0;
            return stream;
        });
        Write(writer, "first\n");
        Write(writer, "second\n");

        await writer.CloseAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(2, opens);
        Assert.Equal("first\nsecond\n", Encoding.UTF8.GetString(stream.ToArray()));
    }

    [Fact]
    public async Task CloseReportsLastFailureAndPathWhenRetriesRunOut()
    {
        using var directory = new TemporaryDirectory();
        var cause = new IOException("share unavailable");
        using var stream = new FailOnceOnSecondWrite();
        var opens = 0;
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) =>
        {
            if (++opens == 1)
            {
                return stream;
            }
            throw cause;
        });
        Write(writer, "first\n");
        Write(writer, "second\n");

        var failure = await Assert.ThrowsAsync<EncodeLogWriteException>(
            () => writer.CloseAsync(TimeSpan.FromSeconds(5)));

        Assert.Equal(6, opens);
        Assert.Same(cause, failure.InnerException);
        Assert.Contains("job-enc.log", failure.Message);
        Assert.Contains("6", failure.Message);
    }

    [Fact]
    public async Task CloseReturnsAnErrorWhileTheWriteIsStillBlocked()
    {
        using var directory = new TemporaryDirectory();
        var stream = new BlockedWrite();
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) => stream);
        Write(writer, "blocked\n");
        try
        {
            await stream.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var failure = await Assert.ThrowsAsync<EncodeLogWriteException>(
                () => writer.CloseAsync(TimeSpan.FromMilliseconds(100)).WaitAsync(TimeSpan.FromSeconds(5)));

            Assert.IsType<TimeoutException>(failure.InnerException);
            Assert.False(stream.Release.Task.IsCompleted);
            Assert.Contains("job-enc.log", failure.Message);
            Assert.Contains("1", failure.Message);
        }
        finally
        {
            stream.Release.TrySetResult();
            await stream.Closed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        Assert.False(stream.Flushed);
    }

    [Fact]
    public async Task DirectoryPreparationReturningAfterTimeoutDoesNotOpenTheLog()
    {
        using var directory = new TemporaryDirectory();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var opens = 0;
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) =>
        {
            Interlocked.Increment(ref opens);
            return new MemoryStream();
        }, _ =>
        {
            started.TrySetResult();
            release.Task.GetAwaiter().GetResult();
        });

        try
        {
            await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var error = await Assert.ThrowsAsync<EncodeLogWriteException>(
                () => writer.CloseAsync(TimeSpan.FromMilliseconds(100)));
            Assert.IsType<TimeoutException>(error.InnerException);
        }
        finally
        {
            release.TrySetResult();
        }

        await RewriteAfterPreviousWriteEnds(directory.LogPath, "new log");
        Assert.Equal(0, opens);
    }

    [Fact]
    public async Task TimedOutRewriteBlocksNewWritesToThatPathUntilItReturns()
    {
        using var directory = new TemporaryDirectory();
        var path = directory.LogPath;
        File.WriteAllText(path, "original");
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var published = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var blocked = LogWriter.RewriteAsync(path, ["first attempt"], Encoding.UTF8, TimeSpan.FromSeconds(1),
            (destination, lines, encoding) =>
            {
                started.TrySetResult();
                release.Task.GetAwaiter().GetResult();
                try
                {
                    File.WriteAllLines(destination, lines, encoding);
                }
                finally
                {
                    published.TrySetResult();
                }
            });
        try
        {
            await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var timeout = await Assert.ThrowsAsync<EncodeLogWriteException>(() => blocked);
            Assert.IsType<TimeoutException>(timeout.InnerException);

            var laterWriter = new LogWriter(path, TimeSpan.Zero, (_, _) =>
                throw new InvalidOperationException("The later writer opened a fenced path."));
            var busy = await Assert.ThrowsAsync<EncodeLogWriteException>(
                () => laterWriter.CloseAsync(TimeSpan.FromSeconds(5)));
            Assert.IsType<IOException>(busy.InnerException);
            await Assert.ThrowsAsync<EncodeLogWriteException>(
                () => LogWriter.RewriteAsync(path, ["second attempt"], Encoding.UTF8));
            Assert.Equal("original", File.ReadAllText(path));
        }
        finally
        {
            release.TrySetResult();
            await published.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }

        await RewriteAfterPreviousWriteEnds(path, "third attempt");
        Assert.Equal(["third attempt"], File.ReadAllLines(path, Encoding.UTF8));
    }

    private static async Task RewriteAfterPreviousWriteEnds(string path, string line)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (true)
        {
            try
            {
                await LogWriter.RewriteAsync(path, [line], Encoding.UTF8);
                return;
            }
            catch (EncodeLogWriteException error) when (error.InnerException is IOException)
            {
                await Task.Delay(10, deadline.Token);
            }
        }
    }

    [Fact]
    public async Task LogWriteFailureKeepsLocalOutputAndHistoryAndReleasesTheOnlyWorker()
    {
        using var directory = new TemporaryDirectory("history.xml");
        var root = Path.GetDirectoryName(directory.LogPath)!;
        var localLog = Path.Combine(root, "console.txt");
        var fixture = new RestQueueTestFixture();
        var server = fixture.Server;
        var history = new DataFile<LogItem>(directory.LogPath);
        RestQueueTestFixture.SetField(server, "logData", new LogData { Items = [] });
        RestQueueTestFixture.SetField(server, "logFile", history);
        RestQueueTestFixture.SetField(server, "drcsManager", new DRCSManager(server));
        RestQueueTestFixture.SetProperty(server, "AppData_", new EncodeServer.AppData
        {
            setting = new Setting(),
            services = new ServiceSetting
            {
                ServiceMap = new Dictionary<int, ServiceSettingElement> { [1] = new() { ServiceId = 1 } }
            }
        });
        var first = Job(1);
        var second = Job(2);
        await fixture.Seed(first, second);

        var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var queue = new ScheduledQueue();
        TranscodeWorker worker = null!;
        bool secondStarted = false;
        worker = new TranscodeWorker(0, server, async _ =>
        {
            if (worker.GetItemId() == second.Id)
            {
                Assert.Equal(QueueState.Failed, first.State);
                secondStarted = true;
                throw new EncodeLogWriteException("second-enc.log", "test", 1, new IOException());
            }

            RestQueueTestFixture.SetField(worker, "logText", new RollingTextLines(100));
            var bytes = Encoding.ASCII.GetBytes("last diagnostic");
            worker.AddBytes(bytes, 0, bytes.Length);
            var writer = new LogWriter(Path.Combine(root, "remote-enc.log"), TimeSpan.Zero,
                (_, _) => throw new IOException("share unavailable"));
            return await worker.FinishProcessLogAsync(localLog, writer);
        });
        var pool = new WorkerPool
        {
            Queue = queue,
            NewWorker = _ => worker,
            OnStart = () => Task.CompletedTask,
            OnFinish = () => { finished.TrySetResult(); return Task.CompletedTask; },
            OnError = (_, _, error) => { finished.TrySetException(error); return Task.CompletedTask; }
        };
        queue.WorkerPool = pool;
        RestQueueTestFixture.SetField(server, "workerPool", pool);
        RestQueueTestFixture.SetField(server, "scheduledQueue", queue);
        queue.AddQueue(first);
        queue.AddQueue(second);
        try
        {
            pool.SetNumParallel(1);
            await finished.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.True(secondStarted);
            Assert.Equal(QueueState.Failed, first.State);
            Assert.Equal(["last diagnostic"], File.ReadAllLines(localLog, Util.AmatsukazeDefaultEncoding));
            var failedLog = Assert.Single(await history.Read(), log => log.SrcPath == first.SrcPath);
            Assert.Equal(first.EncodeStart, failedLog.EncodeStartDate);
            Assert.False(failedLog.Success);
            Assert.Contains("share unavailable", failedLog.Reason);
        }
        finally
        {
            File.Delete(localLog);
        }

        QueueItem Job(int id)
        {
            var item = RestQueueTestFixture.Item(id);
            item.Mode = ProcMode.AutoBatch;
            item.SrcPath = Path.Combine(root, $"input{id}.ts");
            item.DstPath = Path.Combine(root, $"output{id}");
            item.ServiceId = 1;
            item.Order = id;
            item.Profile = new ProfileSetting
            {
                Name = "test",
                DisableMoveInputFile = true,
                DisableChapter = true,
                NoDelogo = true,
                ReqResources = new ReqResource[8]
            };
            return item;
        }
    }

    [Theory]
    [InlineData(ProcMode.AutoBatch, QueueState.Encoding, QueueState.Failed)]
    [InlineData(ProcMode.TrimAdjust, QueueState.Encoding, QueueState.Failed)]
    [InlineData(ProcMode.AutoBatch, QueueState.Canceled, QueueState.Canceled)]
    [InlineData(ProcMode.TrimAdjust, QueueState.Canceled, QueueState.Canceled)]
    public void LogFailureKeepsItsHistoryKeyAndLeavesTheActiveState(
        ProcMode mode, QueueState initial, QueueState expected)
    {
        var start = new DateTime(2026, 12, 1, 2, 45, 27);
        var finish = start.AddSeconds(30);
        var item = new QueueItem
        {
            Mode = mode,
            State = initial,
            EncodeStart = start,
            SrcPath = "sample.ts",
            Profile = new ProfileSetting { Name = "test" }
        };
        const string failure = "share timed out";

        var log = TranscodeWorker.CompleteLogWriteFailure(item, failure, finish);

        Assert.Equal(expected, item.State);
        Assert.Equal(failure, item.FailReason);
        Assert.Equal(finish - start, item.EncodeTime);
        if (item.IsCheck)
        {
            var check = Assert.IsType<CheckLogItem>(log);
            Assert.False(check.Success);
            Assert.Equal(start, check.CheckStartDate);
            Assert.Contains(failure, check.Reason);
        }
        else
        {
            var encode = Assert.IsType<LogItem>(log);
            Assert.False(encode.Success);
            Assert.Equal(start, encode.EncodeStartDate);
            Assert.Contains(failure, encode.Reason);
        }
    }

    [Fact]
    public async Task TemporaryInputCleanupRemovesOnlyTheCopyAndReservation()
    {
        using var directory = new TemporaryDirectory("original.ts");
        var original = directory.LogPath;
        var reservation = Path.Combine(Path.GetDirectoryName(original)!, "work.tmp");
        var copy = reservation + "-in.ts";
        File.WriteAllText(original, "original");
        File.WriteAllText(reservation, "");
        File.Copy(original, copy);

        try
        {
            await TranscodeWorker.DeleteTemporaryInputAsync(copy, reservation, workerId: 0);
            Assert.False(File.Exists(copy));
            Assert.False(File.Exists(reservation));
            Assert.Equal("original", File.ReadAllText(original));
        }
        finally
        {
            File.Delete(copy);
            File.Delete(reservation);
        }
    }

    [Fact]
    public void FlushAddsTheLastUnterminatedConsoleLineWithoutAddingAnEmptyLine()
    {
        var worker = new TranscodeWorker(0, null!);
        var bytes = Encoding.ASCII.GetBytes("first\nlast error");
        worker.AddBytes(bytes, 0, bytes.Length);
        Assert.Equal(["first"], worker.TextLines);

        worker.Flush();
        worker.Flush();

        Assert.Equal(["first", "last error"], worker.TextLines);
    }

    private static void Write(LogWriter writer, string text)
    {
        var bytes = Encoding.UTF8.GetBytes(text);
        writer.Write(bytes, 0, bytes.Length);
    }

    private sealed class FailOnceOnSecondWrite : MemoryStream
    {
        private int writes;

        public override void Write(byte[] buffer, int offset, int count)
        {
            if (++writes == 2)
            {
                throw new IOException("transient disconnect");
            }
            base.Write(buffer, offset, count);
        }

        protected override void Dispose(bool disposing) { }
    }

    private sealed class BlockedWrite : MemoryStream
    {
        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Closed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public bool Flushed { get; private set; }

        public override void Write(byte[] buffer, int offset, int count)
        {
            Started.TrySetResult();
            Release.Task.GetAwaiter().GetResult();
        }

        public override void Flush() => Flushed = true;

        protected override void Dispose(bool disposing)
        {
            base.Dispose(disposing);
            Closed.TrySetResult();
        }
    }

    private sealed class TemporaryDirectory : IDisposable
    {
        private readonly DirectoryInfo directory = Directory.CreateTempSubdirectory("amt-logwriter-");
        public string LogPath { get; }

        public TemporaryDirectory(string logName = "job-enc.log")
        {
            LogPath = Path.Combine(directory.FullName, logName);
        }

        public void Dispose()
        {
            File.Delete(LogPath);
            directory.Delete();
        }
    }
}

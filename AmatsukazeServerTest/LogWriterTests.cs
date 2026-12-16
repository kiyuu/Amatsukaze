using System.Text;
using Amatsukaze.Server;
using Xunit;

namespace AmatsukazeServerTest;

// Util.LogHandlersはプロセス全体で共有される静的なリストであり、他の試験がUtil.AddLogで列挙するのと
// 並行してこのクラスの試験がハンドラを登録・解除すると競合するため、並列実行しないコレクションに所属させる。
[CollectionDefinition("LogHandlers", DisableParallelization = true)]
public sealed class LogHandlersCollection { }

[Collection("LogHandlers")]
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

        await writer.CloseAsync(Timeout.InfiniteTimeSpan);

        Assert.Equal("first\nsecond\n", File.ReadAllText(path));
        await LogWriter.RewriteCore(path, ["formatted"], Encoding.UTF8,
            Timeout.InfiniteTimeSpan, File.WriteAllLines, TimeProvider.System).WaitTask;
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
            await writer.CloseAsync(Timeout.InfiniteTimeSpan);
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

        await LogWriter.RewriteCore(path, ["formatted"], Encoding.UTF8,
            Timeout.InfiniteTimeSpan, File.WriteAllLines, TimeProvider.System).WaitTask;

        Assert.Equal(["formatted"], File.ReadAllLines(path, Encoding.UTF8));
        Assert.Equal([path], Directory.GetFiles(Path.GetDirectoryName(path)!));
    }

    [Fact]
    public async Task CloseRecoversFromTransientWriteFailureWithoutOverwritingEarlierBytes()
    {
        using var directory = new TemporaryDirectory();
        using var stream = new FailOnceOnSecondWrite();
        var opens = 0;
        var modes = new List<FileMode>();
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, mode) =>
        {
            opens++;
            modes.Add(mode);
            stream.Position = 0;
            return stream;
        });
        Write(writer, "first\n");
        Write(writer, "second\n");

        await writer.CloseAsync(Timeout.InfiniteTimeSpan);

        Assert.Equal(2, opens);
        Assert.Equal([FileMode.Create, FileMode.Open], modes);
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
            () => writer.CloseAsync(Timeout.InfiniteTimeSpan));

        Assert.Equal(6, opens);
        Assert.Same(cause, failure.InnerException);
        Assert.Contains("job-enc.log", failure.Message);
        Assert.Contains("6", failure.Message);
    }

    [Fact]
    public async Task CloseReturnsAnErrorWhileTheWriteIsStillBlocked()
    {
        using var directory = new TemporaryDirectory();
        var clock = new FakeTimeProvider();
        var timers = clock.ObserveTimers();
        var stream = new BlockedWrite();
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) => stream);
        Write(writer, "blocked\n");
        try
        {
            await stream.Started.Task;
            var close = writer.CloseAsync(TimeSpan.FromMilliseconds(100), clock);
            Assert.Equal(TimeSpan.FromMilliseconds(100), await timers.ReadAsync());
            clock.Advance(TimeSpan.FromMilliseconds(100) - TimeSpan.FromTicks(1));
            Assert.False(close.IsCompleted);
            clock.Advance(TimeSpan.FromTicks(1));
            var failure = await Assert.ThrowsAsync<EncodeLogWriteException>(() => close);

            Assert.IsType<TimeoutException>(failure.InnerException);
            Assert.False(stream.Release.Task.IsCompleted);
            Assert.Contains("job-enc.log", failure.Message);
            Assert.Contains("1", failure.Message);
        }
        finally
        {
            stream.Release.TrySetResult();
            await stream.Closed.Task;
        }
        Assert.False(stream.Flushed);
    }

    [Fact]
    public async Task DirectoryPreparationReturningAfterTimeoutDoesNotOpenTheLog()
    {
        using var directory = new TemporaryDirectory();
        var clock = new FakeTimeProvider();
        var timers = clock.ObserveTimers();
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
            await started.Task;
            var close = writer.CloseAsync(TimeSpan.FromMilliseconds(100), clock);
            Assert.Equal(TimeSpan.FromMilliseconds(100), await timers.ReadAsync());
            clock.Advance(TimeSpan.FromMilliseconds(100) - TimeSpan.FromTicks(1));
            Assert.False(close.IsCompleted);
            clock.Advance(TimeSpan.FromTicks(1));
            var error = await Assert.ThrowsAsync<EncodeLogWriteException>(() => close);
            Assert.IsType<TimeoutException>(error.InnerException);
        }
        finally
        {
            release.TrySetResult();
        }

        // 書き込み側の終了を待つため、もう一度Closeする（例外の種類は問わない）。
        try
        {
            await writer.CloseAsync(Timeout.InfiniteTimeSpan);
        }
        catch (Exception)
        {
        }
        await LogWriter.RewriteCore(directory.LogPath, ["new log"], Encoding.UTF8,
            Timeout.InfiniteTimeSpan, File.WriteAllLines, TimeProvider.System).WaitTask;
        Assert.Equal(0, opens);
    }

    [Fact]
    public async Task TimedOutRewriteBlocksNewWritesToThatPathUntilItReturns()
    {
        using var directory = new TemporaryDirectory();
        var path = directory.LogPath;
        File.WriteAllText(path, "original");
        var clock = new FakeTimeProvider();
        var timers = clock.ObserveTimers();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var published = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var (blocked, underlyingWork) = LogWriter.RewriteCore(path, ["first attempt"], Encoding.UTF8, TimeSpan.FromSeconds(1),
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
            }, clock);
        try
        {
            await started.Task;
            Assert.Equal(TimeSpan.FromSeconds(1), await timers.ReadAsync());
            clock.Advance(TimeSpan.FromSeconds(1) - TimeSpan.FromTicks(1));
            Assert.False(blocked.IsCompleted);
            clock.Advance(TimeSpan.FromTicks(1));
            var timeout = await Assert.ThrowsAsync<EncodeLogWriteException>(() => blocked);
            Assert.IsType<TimeoutException>(timeout.InnerException);

            var laterWriter = new LogWriter(path, TimeSpan.Zero, (_, _) =>
                throw new InvalidOperationException("The later writer opened a fenced path."));
            var busy = await Assert.ThrowsAsync<EncodeLogWriteException>(
                () => laterWriter.CloseAsync(Timeout.InfiniteTimeSpan));
            Assert.IsType<IOException>(busy.InnerException);
            await Assert.ThrowsAsync<EncodeLogWriteException>(
                () => LogWriter.RewriteCore(path, ["second attempt"], Encoding.UTF8,
                    Timeout.InfiniteTimeSpan, File.WriteAllLines, TimeProvider.System).WaitTask);
            Assert.Equal("original", File.ReadAllText(path));
        }
        finally
        {
            release.TrySetResult();
            await published.Task;
        }

        // タイムアウトした書き込み作業の終了を待つ。
        await underlyingWork;
        await LogWriter.RewriteCore(path, ["third attempt"], Encoding.UTF8,
            Timeout.InfiniteTimeSpan, File.WriteAllLines, TimeProvider.System).WaitTask;
        Assert.Equal(["third attempt"], File.ReadAllLines(path, Encoding.UTF8));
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
            await TranscodeWorker.DeleteTemporaryInputAsync(copy, reservation, 0,
                Timeout.InfiniteTimeSpan, TimeProvider.System);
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
    public async Task QueuedLogIsDroppedWhenTheWriterIsBlockedBeyondTheLimit()
    {
        using var directory = new TemporaryDirectory();
        using var stream = new GatedWriteStream();
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) => stream,
            maxQueuedLogBytes: 10);

        Write(writer, "first\n");
        try
        {
            await stream.Started.Task;
            Write(writer, "second");
            Write(writer, "third!");

            Assert.Equal(6, writer.DroppedLogBytes);
            Assert.Equal(6, writer.QueuedLogBytes);
        }
        finally
        {
            stream.Release.TrySetResult();
        }

        await writer.CloseAsync(Timeout.InfiniteTimeSpan);
        Assert.Equal("first\nsecond", Encoding.UTF8.GetString(stream.ToArray()));
        Assert.Equal(6, writer.DroppedLogBytes);
        Assert.Equal(0, writer.QueuedLogBytes);
    }

    [Fact]
    public async Task CloseReportsDroppedLogBytes()
    {
        using var directory = new TemporaryDirectory();
        using var stream = new GatedWriteStream();
        var messages = new List<string>();
        Action<string> handler = messages.Add;
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) => stream,
            maxQueuedLogBytes: 10);
        Util.LogHandlers.Add(handler);
        try
        {
            Write(writer, "first\n");
            await stream.Started.Task;
            Write(writer, "second");
            Write(writer, "third!");

            stream.Release.TrySetResult();
            await writer.CloseAsync(Timeout.InfiniteTimeSpan);
        }
        finally
        {
            Util.LogHandlers.Remove(handler);
            stream.Release.TrySetResult();
        }

        Assert.Equal(6, writer.DroppedLogBytes);
        var report = Assert.Single(messages, message => message.Contains("エンコードログの一部が破棄されました"));
        Assert.Contains("6 bytes", report);
        Assert.Contains("job-enc.log", report);
    }

    [Fact]
    public async Task QueuedMessagesAreCappedByCount()
    {
        using var directory = new TemporaryDirectory();
        using var stream = new GatedWriteStream();
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) => stream);

        Write(writer, "first\n");
        try
        {
            await stream.Started.Task;
            for (var i = 0; i < 8192; i++)
            {
                Write(writer, "x");
            }
            Write(writer, "y");

            Assert.Equal(1, writer.DroppedLogBytes);
            Assert.Equal(8192, writer.QueuedLogBytes);
        }
        finally
        {
            stream.Release.TrySetResult();
        }

        await writer.CloseAsync(Timeout.InfiniteTimeSpan);
        Assert.Equal(0, writer.QueuedLogBytes);
        Assert.Equal("first\n" + new string('x', 8192), Encoding.UTF8.GetString(stream.ToArray()));
    }

    [Fact]
    public async Task ConcurrentProducersDoNotCorruptOrLoseWrites()
    {
        using var directory = new TemporaryDirectory();
        var writer = new LogWriter(directory.LogPath);
        var expected = new List<string>();
        var producers = new List<Task>();
        foreach (var prefix in new[] { "A", "B" })
        {
            var lines = new List<string>();
            for (var i = 0; i < 1000; i++)
            {
                lines.Add($"{prefix}{i:D4}\n");
            }
            expected.AddRange(lines.Select(line => line.TrimEnd('\n')));
            producers.Add(Task.Run(() =>
            {
                foreach (var line in lines)
                {
                    Write(writer, line);
                }
            }));
        }

        await Task.WhenAll(producers);
        await writer.CloseAsync(Timeout.InfiniteTimeSpan);

        Assert.Equal(0, writer.DroppedLogBytes);
        Assert.Equal(0, writer.QueuedLogBytes);
        var actual = File.ReadAllLines(directory.LogPath);
        Assert.Equal(expected.OrderBy(line => line), actual.OrderBy(line => line));
    }

    [Fact]
    public async Task WriteAfterCloseIsDroppedWithoutLeakingQueueCounters()
    {
        using var directory = new TemporaryDirectory();
        using var stream = new MemoryStream();
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) => stream);
        Write(writer, "first\n");
        await writer.CloseAsync(Timeout.InfiniteTimeSpan);

        Write(writer, "later");

        Assert.Equal(5, writer.DroppedLogBytes);
        Assert.Equal(0, writer.QueuedLogBytes);
        Assert.Equal("first\n", Encoding.UTF8.GetString(stream.ToArray()));
    }

    [Fact]
    public async Task FinishProcessLogSafelyKeepsLinesWhenTheRawLogWriterFails()
    {
        using var directory = new TemporaryDirectory();
        var root = Path.GetDirectoryName(directory.LogPath)!;
        var localLog = Path.Combine(root, "console.txt");
        var worker = new TranscodeWorker(0, null!);
        RestQueueTestFixture.SetField(worker, "logText", new RollingTextLines(100));
        var bytes = Encoding.ASCII.GetBytes("last diagnostic");
        worker.AddBytes(bytes, 0, bytes.Length);
        var writer = new LogWriter(Path.Combine(root, "remote-enc.log"), TimeSpan.Zero,
            (_, _) => throw new IOException("share unavailable"));

        try
        {
            var lines = await worker.FinishProcessLogSafelyAsync(localLog, writer, Timeout.InfiniteTimeSpan);

            Assert.Equal(["last diagnostic"], lines);
            Assert.Equal(["last diagnostic"], File.ReadAllLines(localLog, Util.AmatsukazeDefaultEncoding));
        }
        finally
        {
            File.Delete(localLog);
        }
    }

    [Fact]
    public async Task FinishProcessLogSafelyTimesOutBlockedWriterWithDefaultTimeoutAndKeepsLines()
    {
        using var directory = new TemporaryDirectory();
        var root = Path.GetDirectoryName(directory.LogPath)!;
        var localLog = Path.Combine(root, "console.txt");
        var clock = new FakeTimeProvider();
        var timers = clock.ObserveTimers();
        var worker = new TranscodeWorker(0, null!);
        RestQueueTestFixture.SetField(worker, "logText", new RollingTextLines(100));
        var bytes = Encoding.ASCII.GetBytes("last diagnostic");
        worker.AddBytes(bytes, 0, bytes.Length);
        var stream = new BlockedWrite();
        var writer = new LogWriter(Path.Combine(root, "remote-enc.log"), TimeSpan.Zero, (_, _) => stream);
        Write(writer, "raw diagnostic\n");

        try
        {
            await stream.Started.Task;
            // 製品経路と同じくタイムアウトは未指定とし、既定値へのフォールバックだけを偽時計で進める。
            var finish = worker.FinishProcessLogSafelyAsync(localLog, writer, timeout: null, clock: clock);
            Assert.Equal(LogWriter.FinishTimeout, await timers.ReadAsync());
            clock.Advance(LogWriter.FinishTimeout - TimeSpan.FromTicks(1));
            Assert.False(finish.IsCompleted);
            clock.Advance(TimeSpan.FromTicks(1));

            var lines = await finish;
            Assert.Equal(["last diagnostic"], lines);
            Assert.Equal(["last diagnostic"], File.ReadAllLines(localLog, Util.AmatsukazeDefaultEncoding));
        }
        finally
        {
            stream.Release.TrySetResult();
            await stream.Closed.Task;
            File.Delete(localLog);
        }
    }

    [Fact]
    public async Task PrepareOutputLogDirectoryCreatesTheParentBeforeStarting()
    {
        using var directory = new TemporaryDirectory();
        var root = Path.GetDirectoryName(directory.LogPath)!;
        var nested = Path.Combine(root, "a", "b");
        try
        {
            await TranscodeWorker.PrepareOutputLogDirectoryAsync(Path.Combine(nested, "job-enc.log"),
                Timeout.InfiniteTimeSpan, TimeProvider.System);
            await TranscodeWorker.PrepareOutputLogDirectoryAsync(null);

            Assert.True(Directory.Exists(nested));
        }
        finally
        {
            if (Directory.Exists(Path.Combine(root, "a")))
            {
                Directory.Delete(Path.Combine(root, "a"), true);
            }
        }
    }

    [Fact]
    public async Task PrepareOutputLogDirectoryFailsFastWhenTheParentCannotBeCreated()
    {
        using var directory = new TemporaryDirectory();
        var root = Path.GetDirectoryName(directory.LogPath)!;
        var fileComponent = Path.Combine(root, "not-a-directory");
        File.WriteAllText(fileComponent, "x");
        try
        {
            var error = await Assert.ThrowsAnyAsync<Exception>(() =>
                TranscodeWorker.PrepareOutputLogDirectoryAsync(Path.Combine(fileComponent, "job-enc.log"),
                    Timeout.InfiniteTimeSpan, TimeProvider.System));
            // OS によって IOException（そのサブクラスを含む）または UnauthorizedAccessException にマップされる。
            Assert.True(error is IOException || error is UnauthorizedAccessException,
                $"想定外の例外型です: {error.GetType()}");
        }
        finally
        {
            File.Delete(fileComponent);
        }
    }

    [Fact]
    public async Task PrepareOutputLogDirectoryTimesOutWithFakeClockWhenCreationBlocks()
    {
        var clock = new FakeTimeProvider();
        var timers = clock.ObserveTimers();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var prepare = TranscodeWorker.PrepareOutputLogDirectoryAsync("dummy/job-enc.log",
            TimeSpan.FromSeconds(5), clock,
            _ =>
            {
                started.TrySetResult();
                release.Task.GetAwaiter().GetResult();
                done.TrySetResult();
            });
        try
        {
            await started.Task;
            Assert.Equal(TimeSpan.FromSeconds(5), await timers.ReadAsync());
            clock.Advance(TimeSpan.FromSeconds(5) - TimeSpan.FromTicks(1));
            Assert.False(prepare.IsCompleted);
            clock.Advance(TimeSpan.FromTicks(1));

            await Assert.ThrowsAsync<TimeoutException>(() => prepare);
        }
        finally
        {
            release.TrySetResult();
        }
        await done.Task;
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

    [Fact]
    public async Task WriteValidatesArgumentsBeforeReservingAndRespectsOffset()
    {
        using var directory = new TemporaryDirectory();
        using var stream = new MemoryStream();
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) => stream);

        Assert.Throws<ArgumentNullException>(() => writer.Write(null!, 0, 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => writer.Write(new byte[1], 0, -1));
        Assert.Throws<ArgumentException>(() => writer.Write(new byte[1], 1, 1));
        Assert.Equal(0, writer.QueuedLogBytes);
        Assert.Equal(0, writer.DroppedLogBytes);

        var buf = Encoding.UTF8.GetBytes("xxhello\n");
        writer.Write(buf, 2, 6);
        await writer.CloseAsync(Timeout.InfiniteTimeSpan);
        Assert.Equal("hello\n", Encoding.UTF8.GetString(stream.ToArray()));
    }

    [Fact]
    public async Task FlushFailureRetriesAndKeepsContent()
    {
        using var directory = new TemporaryDirectory();
        using var stream = new FlushFailOnceStream();
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) =>
        {
            stream.Position = 0;
            return stream;
        });
        Write(writer, "first\n");
        Write(writer, "second\n");

        await writer.CloseAsync(Timeout.InfiniteTimeSpan);

        Assert.Equal(3, stream.FlushCalls);
        Assert.Equal("first\nsecond\n", Encoding.UTF8.GetString(stream.ToArray()));
    }

    [Fact]
    public async Task PartialWriteFailureRetriesAndKeepsContent()
    {
        using var directory = new TemporaryDirectory();
        using var stream = new PartialWriteOnceStream();
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) =>
        {
            stream.Position = 0;
            return stream;
        });
        Write(writer, "first\n");
        Write(writer, "second\n");

        await writer.CloseAsync(Timeout.InfiniteTimeSpan);

        Assert.Equal("first\nsecond\n", Encoding.UTF8.GetString(stream.ToArray()));
    }

    [Fact]
    public async Task DisposeFailureOnRetryStillRetries()
    {
        using var directory = new TemporaryDirectory();
        using var stream = new DisposeThrowsOnceStream();
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) =>
        {
            stream.Position = 0;
            return stream;
        });
        Write(writer, "first\n");
        Write(writer, "second\n");

        await writer.CloseAsync(Timeout.InfiniteTimeSpan);

        Assert.Equal("first\nsecond\n", Encoding.UTF8.GetString(stream.ToArray()));
    }

    [Fact]
    public async Task LogCreationFailureRetriesSixTimesAndReportsOperation()
    {
        using var directory = new TemporaryDirectory();
        var cause = new IOException("share unavailable");
        var opens = 0;
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) =>
        {
            opens++;
            throw cause;
        });
        Write(writer, "first\n");

        var failure = await Assert.ThrowsAsync<EncodeLogWriteException>(
            () => writer.CloseAsync(Timeout.InfiniteTimeSpan));

        Assert.Equal(6, opens);
        Assert.Same(cause, failure.InnerException);
        Assert.Contains("作成", failure.Message);
        Assert.Contains("6", failure.Message);
    }

    [Fact]
    public async Task RewriteFailureRetriesSixTimes()
    {
        using var directory = new TemporaryDirectory();
        var cause = new IOException("rewrite unavailable");
        var calls = 0;

        var failure = await Assert.ThrowsAsync<EncodeLogWriteException>(() =>
            LogWriter.RewriteCore(directory.LogPath, ["x"], Encoding.UTF8, Timeout.InfiniteTimeSpan,
                (_, _, _) => { calls++; throw cause; }, TimeProvider.System, TimeSpan.Zero).WaitTask);

        Assert.Equal(6, calls);
        Assert.Same(cause, failure.InnerException);
        Assert.Contains("整形ログの書き込み", failure.Message);
        Assert.Contains("6", failure.Message);
    }

    [Fact]
    public async Task FinishProcessLogSafelyKeepsLinesWhenLocalWriteOnlyFails()
    {
        using var directory = new TemporaryDirectory();
        var root = Path.GetDirectoryName(directory.LogPath)!;
        var fileComponent = Path.Combine(root, "not-a-directory");
        File.WriteAllText(fileComponent, "x");
        try
        {
            var localLog = Path.Combine(fileComponent, "console.txt");
            var worker = new TranscodeWorker(0, null!);
            RestQueueTestFixture.SetField(worker, "logText", new RollingTextLines(100));
            var bytes = Encoding.ASCII.GetBytes("last diagnostic");
            worker.AddBytes(bytes, 0, bytes.Length);
            using var stream = new MemoryStream();
            var writer = new LogWriter(Path.Combine(root, "remote-enc.log"), TimeSpan.Zero, (_, _) => stream);

            var lines = await worker.FinishProcessLogSafelyAsync(localLog, writer, Timeout.InfiniteTimeSpan);

            Assert.Equal(["last diagnostic"], lines);
        }
        finally
        {
            File.Delete(fileComponent);
        }
    }

    [Fact]
    public async Task FinishProcessLogSafelyKeepsLinesWhenLocalWriteAndWriterBothFail()
    {
        using var directory = new TemporaryDirectory();
        var root = Path.GetDirectoryName(directory.LogPath)!;
        var fileComponent = Path.Combine(root, "not-a-directory");
        File.WriteAllText(fileComponent, "x");
        try
        {
            var localLog = Path.Combine(fileComponent, "console.txt");
            var worker = new TranscodeWorker(0, null!);
            RestQueueTestFixture.SetField(worker, "logText", new RollingTextLines(100));
            var bytes = Encoding.ASCII.GetBytes("last diagnostic");
            worker.AddBytes(bytes, 0, bytes.Length);
            var writer = new LogWriter(Path.Combine(root, "remote-enc.log"), TimeSpan.Zero,
                (_, _) => throw new IOException("share unavailable"));

            var lines = await worker.FinishProcessLogSafelyAsync(localLog, writer, Timeout.InfiniteTimeSpan);

            Assert.Equal(["last diagnostic"], lines);
        }
        finally
        {
            File.Delete(fileComponent);
        }
    }

    // IOException以外の失敗でも、Safelyラッパーは例外をマスクせず行スナップショットを返して処理を続行させる。
    [Theory]
    [InlineData("argument")]
    [InlineData("notSupported")]
    [InlineData("canceled")]
    public async Task FinishProcessLogSafelyAbsorbsNonIoFailures(string failureKind)
    {
        using var directory = new TemporaryDirectory();
        var root = Path.GetDirectoryName(directory.LogPath)!;
        // argumentの場合はローカル側のパス不正で本体が失敗し、それ以外は書き込み側のオープン失敗でCloseが失敗する。
        var localLog = failureKind == "argument"
            ? Path.Combine(root, "bad\0name.txt")
            : Path.Combine(root, "console.txt");
        Func<string, FileMode, Stream> open = failureKind switch
        {
            "notSupported" => (_, _) => throw new NotSupportedException("書き込み先に未対応"),
            "canceled" => (_, _) => throw new OperationCanceledException("書き込みがキャンセルされました"),
            _ => (_, _) => new MemoryStream(),
        };
        var messages = new List<string>();
        Action<string> handler = messages.Add;
        Util.LogHandlers.Add(handler);
        try
        {
            var worker = new TranscodeWorker(0, null!);
            RestQueueTestFixture.SetField(worker, "logText", new RollingTextLines(100));
            var bytes = Encoding.ASCII.GetBytes("last diagnostic");
            worker.AddBytes(bytes, 0, bytes.Length);
            var writer = new LogWriter(Path.Combine(root, "remote-enc.log"), TimeSpan.Zero, open);

            var lines = await worker.FinishProcessLogSafelyAsync(localLog, writer, Timeout.InfiniteTimeSpan);

            Assert.Equal(["last diagnostic"], lines);
            if (failureKind != "argument")
            {
                Assert.Equal(["last diagnostic"], File.ReadAllLines(localLog, Util.AmatsukazeDefaultEncoding));
            }
            // 吸収した失敗がサーバーログに残ることまで固定する。前提の例外が発生しなければここで落ちる。
            var report = Assert.Single(messages,
                message => message.Contains("エンコードログの確定に失敗しました。処理を続行します"));
            if (failureKind == "notSupported")
            {
                Assert.Contains("書き込み先に未対応", report);
            }
        }
        finally
        {
            Util.LogHandlers.Remove(handler);
            if (failureKind != "argument")
            {
                File.Delete(localLog);
            }
        }
    }

    [Fact]
    public async Task RewriteAndMoveSafelyAbsorbNonIoFailures()
    {
        using var directory = new TemporaryDirectory();
        var root = Path.GetDirectoryName(directory.LogPath)!;
        var worker = new TranscodeWorker(0, null!);
        var messages = new List<string>();
        Action<string> handler = messages.Add;
        Util.LogHandlers.Add(handler);
        try
        {
            // パス不正によるArgumentExceptionでも、整形の書き換え失敗で処理は止まらない。
            await worker.RewriteLogSafelyAsync(Path.Combine(root, "bad\0enc.log"), ["x"],
                Timeout.InfiniteTimeSpan, TimeProvider.System, TimeSpan.Zero);

            var src = Path.Combine(root, "work-enc.json");
            File.WriteAllText(src, "{}", Encoding.UTF8);

            // 移動先のパス不正でも、元の場所のJSONで判定を続ける。
            Assert.Equal(src, await worker.MoveEncodeJsonSafelyAsync(src, Path.Combine(root, "bad\0logbase"),
                Timeout.InfiniteTimeSpan, TimeProvider.System));
            Assert.Equal("{}", File.ReadAllText(src, Encoding.UTF8));

            // 吸収した失敗がサーバーログに残ることまで固定する。前提の例外が発生しなければここで落ちる。
            Assert.Single(messages,
                message => message.Contains("整形ログの書き換えに失敗しました。処理を続行します"));
            Assert.Single(messages,
                message => message.Contains("エンコード結果JSONの移動に失敗しました。元の場所のまま処理を続行します"));
        }
        finally
        {
            Util.LogHandlers.Remove(handler);
        }
    }

    [Fact]
    public async Task DeleteTemporaryInputFirstFailureStillDeletesSecond()
    {
        using var directory = new TemporaryDirectory();
        var root = Path.GetDirectoryName(directory.LogPath)!;
        var first = Path.Combine(root, "first.tmp");
        var second = Path.Combine(root, "second.tmp");
        File.WriteAllText(first, "x");
        File.WriteAllText(second, "x");
        try
        {
            await TranscodeWorker.DeleteTemporaryInputAsync(first, second, 0,
                Timeout.InfiniteTimeSpan, TimeProvider.System,
                path =>
                {
                    if (path == first)
                    {
                        throw new IOException("locked");
                    }
                    File.Delete(path);
                });

            Assert.True(File.Exists(first));
            Assert.False(File.Exists(second));
        }
        finally
        {
            File.Delete(first);
        }
    }

    [Fact]
    public async Task DeleteTemporaryInputTimesOutWithFakeClockAndDoesNotThrow()
    {
        var clock = new FakeTimeProvider();
        var timers = clock.ObserveTimers();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var deleteTask = TranscodeWorker.DeleteTemporaryInputAsync("dummy-copy", null, 0,
            TimeSpan.FromSeconds(5), clock,
            _ =>
            {
                started.TrySetResult();
                release.Task.GetAwaiter().GetResult();
                done.TrySetResult();
            });
        try
        {
            await started.Task;
            Assert.Equal(TimeSpan.FromSeconds(5), await timers.ReadAsync());
            clock.Advance(TimeSpan.FromSeconds(5) - TimeSpan.FromTicks(1));
            Assert.False(deleteTask.IsCompleted);
            clock.Advance(TimeSpan.FromTicks(1));
            await deleteTask;
        }
        finally
        {
            release.TrySetResult();
        }
        await done.Task;
    }

    [Fact]
    public async Task MoveEncodeJsonSafelyTimesOutWithFakeClockAndKeepsOriginalPath()
    {
        using var directory = new TemporaryDirectory();
        var root = Path.GetDirectoryName(directory.LogPath)!;
        var src = Path.Combine(root, "work-enc.json");
        File.WriteAllText(src, "{}");
        var dstBase = Path.Combine(root, "logbase");
        var worker = new TranscodeWorker(0, null!);
        var clock = new FakeTimeProvider();
        var timers = clock.ObserveTimers();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var messages = new List<string>();
        Action<string> handler = messages.Add;
        Util.LogHandlers.Add(handler);

        var moveTask = worker.MoveEncodeJsonSafelyAsync(src, dstBase,
            LogWriter.FinishTimeout, clock,
            (sourcePath, destinationPath) =>
            {
                started.TrySetResult();
                release.Task.GetAwaiter().GetResult();
                File.Copy(sourcePath, destinationPath);
                done.TrySetResult();
            });
        try
        {
            await started.Task;
            Assert.Equal(LogWriter.FinishTimeout, await timers.ReadAsync());
            clock.Advance(LogWriter.FinishTimeout - TimeSpan.FromTicks(1));
            Assert.False(moveTask.IsCompleted);
            clock.Advance(TimeSpan.FromTicks(1));

            Assert.Equal(src, await moveTask);
            Assert.True(File.Exists(src));
            Assert.Single(messages,
                message => message.Contains("エンコード結果JSONの移動を待機中にタイムアウトしました"));
        }
        finally
        {
            Util.LogHandlers.Remove(handler);
            release.TrySetResult();
        }
        await done.Task;
        // タイムアウト後にコピーが終わっても、判定処理が読む元のファイルは削除されない。
        Assert.True(File.Exists(src));
        Assert.True(File.Exists(dstBase + ".json"));
    }

    [Fact]
    public async Task DeleteTemporaryInputNonIOExceptionDoesNotThrow()
    {
        using var directory = new TemporaryDirectory();
        var root = Path.GetDirectoryName(directory.LogPath)!;
        var copy = Path.Combine(root, "copy.tmp");
        File.WriteAllText(copy, "x");
        try
        {
            await TranscodeWorker.DeleteTemporaryInputAsync(copy, null, 0,
                Timeout.InfiniteTimeSpan, TimeProvider.System,
                _ => throw new ArgumentException("bad path"));

            Assert.True(File.Exists(copy));
        }
        finally
        {
            File.Delete(copy);
        }
    }

    [Fact]
    public async Task TimedOutLogWriterBlocksRewriteUntilItReturns()
    {
        using var directory = new TemporaryDirectory();
        var path = directory.LogPath;
        var clock = new FakeTimeProvider();
        var timers = clock.ObserveTimers();
        var stream = new BlockedWrite();
        var writer = new LogWriter(path, TimeSpan.Zero, (_, _) => stream);
        Write(writer, "blocked\n");
        try
        {
            await stream.Started.Task;
            var close = writer.CloseAsync(TimeSpan.FromMilliseconds(100), clock);
            Assert.Equal(TimeSpan.FromMilliseconds(100), await timers.ReadAsync());
            clock.Advance(TimeSpan.FromMilliseconds(100) - TimeSpan.FromTicks(1));
            Assert.False(close.IsCompleted);
            clock.Advance(TimeSpan.FromTicks(1));
            var failure = await Assert.ThrowsAsync<EncodeLogWriteException>(() => close);
            Assert.IsType<TimeoutException>(failure.InnerException);

            var busy = await Assert.ThrowsAsync<EncodeLogWriteException>(() =>
                LogWriter.RewriteCore(path, ["formatted"], Encoding.UTF8, Timeout.InfiniteTimeSpan,
                    File.WriteAllLines, TimeProvider.System).WaitTask);
            Assert.IsType<IOException>(busy.InnerException);
            Assert.False(File.Exists(path));
        }
        finally
        {
            stream.Release.TrySetResult();
            await stream.Closed.Task;
        }

        try
        {
            await writer.CloseAsync(Timeout.InfiniteTimeSpan);
        }
        catch (Exception)
        {
        }
        await LogWriter.RewriteCore(path, ["formatted"], Encoding.UTF8, Timeout.InfiniteTimeSpan,
            File.WriteAllLines, TimeProvider.System).WaitTask;
        Assert.Equal(["formatted"], File.ReadAllLines(path, Encoding.UTF8));
    }

    [Fact]
    public async Task CloseFailureStillReportsDroppedBytes()
    {
        using var directory = new TemporaryDirectory();
        var clock = new FakeTimeProvider();
        var timers = clock.ObserveTimers();
        using var stream = new GatedWriteStream();
        var messages = new List<string>();
        Action<string> handler = messages.Add;
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) => stream,
            maxQueuedLogBytes: 10);
        Util.LogHandlers.Add(handler);
        try
        {
            Write(writer, "first\n");
            await stream.Started.Task;
            Write(writer, "second");
            Write(writer, "third!");
            Assert.Equal(6, writer.DroppedLogBytes);

            var close = writer.CloseAsync(TimeSpan.FromMilliseconds(100), clock);
            Assert.Equal(TimeSpan.FromMilliseconds(100), await timers.ReadAsync());
            clock.Advance(TimeSpan.FromMilliseconds(100) - TimeSpan.FromTicks(1));
            Assert.False(close.IsCompleted);
            clock.Advance(TimeSpan.FromTicks(1));
            var failure = await Assert.ThrowsAsync<EncodeLogWriteException>(() => close);
            Assert.IsType<TimeoutException>(failure.InnerException);

            // 入口で捨てた6バイトに、Close時にドレインして捨てた6バイトが加わる。
            Assert.Equal(12, writer.DroppedLogBytes);
            Assert.Contains(messages, message => message.Contains("12 bytes"));
        }
        finally
        {
            Util.LogHandlers.Remove(handler);
            stream.Release.TrySetResult();
            try
            {
                await writer.CloseAsync(Timeout.InfiniteTimeSpan);
            }
            catch (Exception)
            {
            }
        }
        // 解放後に書き込み自体は完了した1件目は、キャンセルされても「破棄」には数えない。
        Assert.Equal(12, writer.DroppedLogBytes);
    }

    [Fact]
    public async Task DroppedBytesReportRetriesAfterHandlerFailure()
    {
        using var directory = new TemporaryDirectory();
        using var stream = new GatedWriteStream();
        var messages = new List<string>();
        var handlerThrows = true;
        Action<string> handler = message =>
        {
            if (handlerThrows)
            {
                handlerThrows = false;
                throw new InvalidOperationException("handler failed");
            }
            messages.Add(message);
        };
        var writer = new LogWriter(directory.LogPath, TimeSpan.Zero, (_, _) => stream,
            maxQueuedLogBytes: 10);
        Util.LogHandlers.Add(handler);
        try
        {
            Write(writer, "first\n");
            await stream.Started.Task;
            Write(writer, "second");
            Write(writer, "third!");
            stream.Release.TrySetResult();

            await writer.CloseAsync(Timeout.InfiniteTimeSpan);
            // 1回目はハンドラが例外を投げたため、通知は記録されていない。
            Assert.Empty(messages);

            await writer.CloseAsync(Timeout.InfiniteTimeSpan);
            var report = Assert.Single(messages, message => message.Contains("エンコードログの一部が破棄されました"));
            Assert.Contains("6 bytes", report);
        }
        finally
        {
            Util.LogHandlers.Remove(handler);
            stream.Release.TrySetResult();
        }
    }

    [Fact]
    public async Task RewriteLogSafelyAbsorbsFailureAndMoveEncodeJsonSafelyKeepsOriginalOnFailure()
    {
        using var directory = new TemporaryDirectory();
        var root = Path.GetDirectoryName(directory.LogPath)!;
        var fileComponent = Path.Combine(root, "not-a-directory");
        File.WriteAllText(fileComponent, "x");
        var worker = new TranscodeWorker(0, null!);
        try
        {
            var badLog = Path.Combine(fileComponent, "job-enc.log");
            await worker.RewriteLogSafelyAsync(badLog, ["x"],
                Timeout.InfiniteTimeSpan, TimeProvider.System, TimeSpan.Zero);

            var src = Path.Combine(root, "work-enc.json");
            File.WriteAllText(src, "{}");
            var dstBase = Path.Combine(root, "logbase");
            File.WriteAllText(dstBase + ".json", "existing");
            Assert.Equal(src, await worker.MoveEncodeJsonSafelyAsync(src, dstBase,
                Timeout.InfiniteTimeSpan, TimeProvider.System));
            Assert.True(File.Exists(src));
            Assert.Equal("existing", File.ReadAllText(dstBase + ".json"));

            var src2 = Path.Combine(root, "work2-enc.json");
            File.WriteAllText(src2, "{}");
            var dstBase2 = Path.Combine(root, "logbase2");
            Assert.Equal(dstBase2 + ".json", await worker.MoveEncodeJsonSafelyAsync(src2, dstBase2,
                Timeout.InfiniteTimeSpan, TimeProvider.System));
            Assert.False(File.Exists(src2));
        }
        finally
        {
            File.Delete(fileComponent);
        }
    }

    [Fact]
    public async Task JapaneseLogLineRoundTripsWithUtf8()
    {
        using var directory = new TemporaryDirectory();
        var writer = new LogWriter(directory.LogPath);
        Write(writer, "日本語ログ\n");

        await writer.CloseAsync(Timeout.InfiniteTimeSpan);

        Assert.Equal("日本語ログ\n", File.ReadAllText(directory.LogPath, Encoding.UTF8));
        await LogWriter.RewriteCore(directory.LogPath, ["日本語ログ"], Encoding.UTF8,
            Timeout.InfiniteTimeSpan, File.WriteAllLines, TimeProvider.System).WaitTask;
        Assert.Equal(["日本語ログ"], File.ReadAllLines(directory.LogPath, Encoding.UTF8));
    }

    [Fact]
    public async Task MultibyteLongFileNameSucceedsOnWindowsAndFailsOnLinux()
    {
        using var directory = new TemporaryDirectory(new string('あ', 100) + "-enc.log");
        var path = directory.LogPath;

        if (OperatingSystem.IsWindows())
        {
            await LogWriter.RewriteCore(path, ["x"], Encoding.UTF8, Timeout.InfiniteTimeSpan,
                File.WriteAllLines, TimeProvider.System).WaitTask;
            Assert.Equal(["x"], File.ReadAllLines(path, Encoding.UTF8));
        }
        else
        {
            // 100文字でもUTF-8で300バイトを超え、LinuxのNAME_MAX(255バイト)で失敗する。
            var failure = await Assert.ThrowsAsync<EncodeLogWriteException>(() =>
                LogWriter.RewriteCore(path, ["x"], Encoding.UTF8, Timeout.InfiniteTimeSpan,
                    File.WriteAllLines, TimeProvider.System, TimeSpan.Zero).WaitTask);
            Assert.IsAssignableFrom<IOException>(failure.InnerException);
        }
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

    private sealed class GatedWriteStream : MemoryStream
    {
        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override void Write(byte[] buffer, int offset, int count)
        {
            Started.TrySetResult();
            Release.Task.GetAwaiter().GetResult();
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

    private sealed class FlushFailOnceStream : MemoryStream
    {
        public int FlushCalls;

        public override void Flush()
        {
            if (++FlushCalls == 2)
            {
                throw new IOException("flush failed");
            }
            base.Flush();
        }

        protected override void Dispose(bool disposing) { }
    }

    private sealed class PartialWriteOnceStream : MemoryStream
    {
        private int writes;

        public override void Write(byte[] buffer, int offset, int count)
        {
            if (++writes == 2)
            {
                base.Write(buffer, offset, 3);
                throw new IOException("partial write failed");
            }
            base.Write(buffer, offset, count);
        }

        protected override void Dispose(bool disposing) { }
    }

    private sealed class DisposeThrowsOnceStream : MemoryStream
    {
        private int writes;
        private bool disposeThrew;

        public override void Write(byte[] buffer, int offset, int count)
        {
            if (++writes == 2)
            {
                throw new IOException("write failed");
            }
            base.Write(buffer, offset, count);
        }

        protected override void Dispose(bool disposing)
        {
            if (!disposeThrew)
            {
                disposeThrew = true;
                throw new ObjectDisposedException(nameof(DisposeThrowsOnceStream));
            }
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
            // 専用の一時ディレクトリごと再帰削除する。個別のFile.Deleteは行わない。
            // 試験で残る検証ファイルや、Linuxで名前が長すぎて作成されなかったファイルへの削除が例外になるのを防ぐ。
            directory.Delete(true);
        }
    }
}

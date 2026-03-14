using System.Diagnostics;
using Diagnostics;
using Grpc.Core;
using Grpc.Net.SharedMemory;

const string SegmentName = "demo_process_monitor";

Console.WriteLine("WorkerApp - Shared Memory gRPC Demo");
Console.WriteLine("====================================");

var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

// Track how many tasks are actively running.
var activeTasks = 0;

// Keep some objects alive across GC cycles so Gen 0/1/2 counts diverge.
// Without long-lived references the heap stays tiny and every GC is a full
// Gen 2 collection, making all three counters identical.
var retained = new List<byte[]>();

// Spin up background tasks that allocate memory and burn some CPU.
for (var i = 0; i < 8; i++)
{
    var id = i;
    _ = Task.Run(async () =>
    {
        Interlocked.Increment(ref activeTasks);
        var rng = new Random(id);
        try
        {
            while (!cts.Token.IsCancellationRequested)
            {
                // Many small, short-lived allocations → Gen 0 pressure.
                for (var n = 0; n < 50; n++)
                {
                    _ = new byte[rng.Next(256, 4096)];
                }

                // Occasionally retain objects so some survive into Gen 1/2,
                // creating distinct collection counts across generations.
                if (rng.Next(100) < 15)
                {
                    var data = new byte[rng.Next(16 * 1024, 128 * 1024)];
                    Array.Fill(data, (byte)id);
                    lock (retained)
                    {
                        retained.Add(data);
                        // Cap at ~200 items so memory doesn't grow unbounded.
                        if (retained.Count > 200)
                        {
                            retained.RemoveRange(0, 50);
                        }
                    }
                }

                // Burn a little CPU.
                var sum = 0.0;
                for (var j = 0; j < 100_000; j++)
                {
                    sum += Math.Sin(j * 0.001);
                }

                await Task.Delay(rng.Next(50, 200), cts.Token);
            }
        }
        catch (OperationCanceledException) { }
        finally
        {
            Interlocked.Decrement(ref activeTasks);
        }
    }, cts.Token);
}

Console.WriteLine("Started 8 background worker tasks.");

// Set up the gRPC server that streams process stats to the monitor.
// maxStreams: 1 enables zero-copy reads — the client deserializes directly
// from the memory-mapped region without intermediate buffer copies.
await using var server = new ShmGrpcServer(SegmentName, maxStreams: 1);

server.MapServerStreaming<StatsRequest, ProcessStats>(
    "/diagnostics.ProcessMonitor/StreamStats",
    async (request, responseStream, context) =>
    {
        var process = Process.GetCurrentProcess();
        var interval = request.IntervalMs > 0 ? request.IntervalMs : 1000;

        try
        {
            while (!context.CancellationToken.IsCancellationRequested)
            {
                process.Refresh();
                ThreadPool.GetAvailableThreads(out var workerAvail, out _);
                ThreadPool.GetMaxThreads(out var workerMax, out _);
                var gcInfo = GC.GetGCMemoryInfo();

                var stats = new ProcessStats
                {
                    WorkingSetBytes = process.WorkingSet64,
                    GcTotalMemory = GC.GetTotalMemory(false),
                    GcGen0Collections = GC.CollectionCount(0),
                    GcGen1Collections = GC.CollectionCount(1),
                    GcGen2Collections = GC.CollectionCount(2),
                    ThreadPoolThreads = workerMax - workerAvail,
                    ThreadPoolPendingWorkItems = ThreadPool.PendingWorkItemCount,
                    ThreadPoolCompletedWorkItems = ThreadPool.CompletedWorkItemCount,
                    ActiveTasks = activeTasks,
                    CpuTimeSeconds = process.TotalProcessorTime.TotalSeconds,
                    GcHeapSize = gcInfo.HeapSizeBytes,
                    GcAllocatedBytes = GC.GetTotalAllocatedBytes(),
                    Timestamp = DateTimeOffset.UtcNow.ToString("HH:mm:ss.fff", System.Globalization.CultureInfo.InvariantCulture),
                };

                await responseStream.WriteAsync(stats);
                await Task.Delay(interval, context.CancellationToken);
            }
        }
        catch (OperationCanceledException) { }
    });

Console.WriteLine($"Streaming stats on shared memory segment: {SegmentName}");
Console.WriteLine("Press Ctrl+C to stop.");
Console.WriteLine();

try
{
    await server.RunAsync(cts.Token);
}
catch (OperationCanceledException) { }

Console.WriteLine("WorkerApp stopped.");

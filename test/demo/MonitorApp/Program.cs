using Diagnostics;
using Grpc.Core;
using Grpc.Net.Client;
using Grpc.Net.SharedMemory;

const string SegmentName = "demo_process_monitor";

Console.WriteLine("MonitorApp - Shared Memory gRPC Demo");
Console.WriteLine("Connecting to WorkerApp...");
Console.WriteLine("(Make sure WorkerApp is running first!)");
Console.WriteLine();

using var channel = GrpcChannel.ForAddress("http://localhost", new GrpcChannelOptions
{
    HttpHandler = new ShmControlHandler(SegmentName),
    DisposeHttpClient = true
});

var client = new ProcessMonitor.ProcessMonitorClient(channel);
using var call = client.StreamStats(new StatsRequest { IntervalMs = 500 });

// Remember starting values so we can show deltas.
long prevAllocated = 0;
long prevCompleted = 0;

Console.Clear();
Console.CursorVisible = false;

var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

try
{
    await foreach (var s in call.ResponseStream.ReadAllAsync(cts.Token))
    {
        var allocDelta = s.GcAllocatedBytes - prevAllocated;
        var completedDelta = s.ThreadPoolCompletedWorkItems - prevCompleted;
        prevAllocated = s.GcAllocatedBytes;
        prevCompleted = s.ThreadPoolCompletedWorkItems;

        Console.SetCursorPosition(0, 0);

        var w = Math.Max(Console.WindowWidth, 56);
        var bar = new string('═', w - 2);

        Write($"╔{bar}╗", ConsoleColor.Cyan);
        WriteCenter("WORKER PROCESS MONITOR", w, ConsoleColor.Yellow);
        WriteCenter($"Updated: {s.Timestamp} UTC", w, ConsoleColor.Gray);
        Write($"╠{bar}╣", ConsoleColor.Cyan);

        WriteSection("MEMORY", w);
        WriteKV("Working Set", FormatBytes(s.WorkingSetBytes), w);
        WriteKV("GC Heap Size", FormatBytes(s.GcHeapSize), w);
        WriteKV("GC Total Memory", FormatBytes(s.GcTotalMemory), w);
        WriteKV("Total Allocated", FormatBytes(s.GcAllocatedBytes), w);
        WriteKV("Alloc Rate", $"{FormatBytes(allocDelta)}/interval", w);

        Write($"╠{bar}╣", ConsoleColor.Cyan);
        WriteSection("GARBAGE COLLECTION", w);
        WriteKV("Gen 0 Collections", $"{s.GcGen0Collections}", w);
        WriteKV("Gen 1 Collections", $"{s.GcGen1Collections}", w);
        WriteKV("Gen 2 Collections", $"{s.GcGen2Collections}", w);

        Write($"╠{bar}╣", ConsoleColor.Cyan);
        WriteSection("THREADS & TASKS", w);
        WriteKV("ThreadPool Threads", $"{s.ThreadPoolThreads}", w);
        WriteKV("Pending Work Items", $"{s.ThreadPoolPendingWorkItems}", w);
        WriteKV("Completed Work Items", $"{s.ThreadPoolCompletedWorkItems} (+{completedDelta})", w);
        WriteKV("Active Worker Tasks", $"{s.ActiveTasks}", w);

        Write($"╠{bar}╣", ConsoleColor.Cyan);
        WriteSection("CPU", w);
        WriteKV("Total CPU Time", $"{s.CpuTimeSeconds:F2}s", w);

        Write($"╚{bar}╝", ConsoleColor.Cyan);

        // Clear any leftover lines below the box.
        var remaining = Console.WindowHeight - Console.CursorTop - 1;
        for (var i = 0; i < remaining; i++)
            Console.Write(new string(' ', w));

        Console.SetCursorPosition(0, Console.CursorTop);
    }
}
catch (OperationCanceledException) { }
catch (Exception ex)
{
    Console.CursorVisible = true;
    Console.WriteLine();
    Console.WriteLine($"Error: {ex.Message}");
    Console.WriteLine("Make sure WorkerApp is running:");
    Console.WriteLine("  cd test\\demo\\WorkerApp && dotnet run");
}
finally
{
    Console.CursorVisible = true;
}

// ── Helpers ──────────────────────────────────────────────────

static string FormatBytes(long bytes)
{
    return bytes switch
    {
        >= 1024 * 1024 * 1024 => $"{bytes / (1024.0 * 1024 * 1024):F2} GB",
        >= 1024 * 1024 => $"{bytes / (1024.0 * 1024):F2} MB",
        >= 1024 => $"{bytes / 1024.0:F2} KB",
        _ => $"{bytes} B"
    };
}

static void Write(string text, ConsoleColor color)
{
    Console.ForegroundColor = color;
    Console.WriteLine(text);
    Console.ResetColor();
}

static void WriteCenter(string text, int width, ConsoleColor color)
{
    var pad = Math.Max(0, (width - 2 - text.Length) / 2);
    Console.ForegroundColor = ConsoleColor.Cyan;
    Console.Write("║");
    Console.ForegroundColor = color;
    Console.Write($"{new string(' ', pad)}{text}{new string(' ', width - 2 - pad - text.Length)}");
    Console.ForegroundColor = ConsoleColor.Cyan;
    Console.WriteLine("║");
    Console.ResetColor();
}

static void WriteSection(string title, int width)
{
    Console.ForegroundColor = ConsoleColor.Cyan;
    Console.Write("║ ");
    Console.ForegroundColor = ConsoleColor.Green;
    Console.Write(title);
    Console.Write(new string(' ', width - 3 - title.Length));
    Console.ForegroundColor = ConsoleColor.Cyan;
    Console.WriteLine("║");
    Console.ResetColor();
}

static void WriteKV(string key, string value, int width)
{
    var label = $"  {key,-24} ";
    Console.ForegroundColor = ConsoleColor.Cyan;
    Console.Write("║");
    Console.ForegroundColor = ConsoleColor.Gray;
    Console.Write(label);
    Console.ForegroundColor = ConsoleColor.White;
    Console.Write(value);
    var remaining = width - 2 - label.Length - value.Length;
    if (remaining > 0) Console.Write(new string(' ', remaining));
    Console.ForegroundColor = ConsoleColor.Cyan;
    Console.WriteLine("║");
    Console.ResetColor();
}

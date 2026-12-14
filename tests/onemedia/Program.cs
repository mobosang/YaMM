// Run with dotnet run --project tests/onemedia. No media server or NuGet packages required.
static void Check(bool condition, string name)
{
    if (!condition) throw new Exception(name);
    Console.WriteLine($"PASS {name}");
}

static CachedChunk Block(int start, int length) => new(start, new byte[length]);

Check(ProbeRanges.Coverage([Block(0, 3), Block(3, 5)], 8) == ChunkCoverage.Complete, "adjacent");
Check(ProbeRanges.Coverage([Block(0, 3), Block(5, 3)], 8) == ChunkCoverage.Sparse, "gap");
Check(ProbeRanges.Coverage([Block(1, 7)], 8) == ChunkCoverage.Sparse, "missing head");
Check(ProbeRanges.Coverage([Block(0, 7)], 8) == ChunkCoverage.Sparse, "missing end");
Check(ProbeRanges.Coverage([Block(0, 3), Block(2, 2), Block(5, 3)], 8) == ChunkCoverage.Invalid,
      "overlap cancels gap in total bytes");
Check(ProbeRanges.Coverage([Block(0, 8), Block(8, 0)], 8) == ChunkCoverage.Invalid, "empty block");
Check(ProbeRanges.Coverage([Block(0, 9)], 8) == ChunkCoverage.Invalid, "past end");

// Keep the first read in flight while a second reader asks for its last third
// plus new bytes. A disjoint request can finish without waiting for either.
const int unit = 16 << 10;
var source = new byte[8 * unit];
new Random(1).NextBytes(source);
var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var reads = new List<(long, int)>();
async Task<byte[]> Fetch(long start, int length, CancellationToken ct)
{
    reads.Add((start, length));
    if (start == 0) await gate.Task.WaitAsync(ct);
    return source.AsSpan((int)start, length).ToArray();
}

using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
var cache = new ProbeRanges(source.Length, source.Length, Fetch);
var head = new byte[3 * unit];
var overlap = new byte[2 * unit];
var first = cache.ReadAsync(0, head, timeout.Token);
var second = cache.ReadAsync(2 * unit, overlap, timeout.Token);
await cache.ReadAsync(5 * unit, new byte[3 * unit], timeout.Token);
gate.SetResult();
await first;
await second;
Check(head.SequenceEqual(source[..head.Length]) && overlap.SequenceEqual(source[(2*unit)..(4*unit)]),
      "concurrent readers get correct bytes");
Check(reads.Count == 3 && reads.Sum(r => r.Item2) == 7 * unit &&
      ProbeRanges.Coverage(cache.Snapshot(), source.Length) == ChunkCoverage.Sparse,
      "no duplicate reads or speculative gap filling");
await cache.ReadAsync(4 * unit, new byte[unit], timeout.Token);
Check(!cache.BudgetExceeded && reads.Count == 4 &&
      cache.Snapshot().SelectMany(c => c.Data).SequenceEqual(source) &&
      ProbeRanges.Coverage(cache.Snapshot(), source.Length) == ChunkCoverage.Complete,
      "full coverage only after the missing range was requested");

// A failed reservation must neither poison the cache nor refund the traffic budget.
int attempts = 0;
var retry = new ProbeRanges(2 * unit, 2 * unit, (_, length, _) =>
    ++attempts == 1 ? Task.FromException<byte[]>(new IOException()) : Task.FromResult(new byte[length]));
try { await retry.ReadAsync(0, new byte[unit], timeout.Token); }
catch (IOException) { }
Check(retry.Snapshot().Count == 0, "failed download excluded");
await retry.ReadAsync(0, new byte[unit], timeout.Token);
Check(attempts == 2 && retry.Snapshot().Count == 1, "later read can retry the failed range");
try { await retry.ReadAsync(unit, new byte[unit], timeout.Token); }
catch (IOException) { }
Check(retry.BudgetExceeded && attempts == 2, "failed download still charged to budget");

reads.Clear();
var seeded = new ProbeRanges(source.Length, 2 * unit, Fetch);
seeded.Seed([new(0, source[..(3*unit)]), new(5*unit, source[(5*unit)..])]);
var all = new byte[source.Length];
await seeded.ReadAsync(0, all, timeout.Token);
Check(all.SequenceEqual(source) && reads.SequenceEqual([(3L*unit, 2*unit)]),
      "playback head and tail reused, only gap costs network budget");
Check(ProbeRanges.Coverage(seeded.Snapshot(), source.Length) == ChunkCoverage.Complete,
      "validated original spans participate in coverage");
try
{
    new ProbeRanges(10, 10, Fetch).Seed([Block(0, 6), Block(5, 5)]);
    throw new Exception("overlap accepted");
}
catch (InvalidDataException) { Check(true, "bad seed rejected"); }

var fragments = Enumerable.Range(0, 129).Select(i => Block(i, 1)).ToArray();
var atLimit = new ProbeRanges(129, 129, Fetch);
atLimit.Seed(fragments[..128]);
Check(atLimit.Snapshot().Count == 128, "128 original spans accepted");
try
{
    new ProbeRanges(129, 129, Fetch).Seed(fragments);
    throw new Exception("129 spans accepted");
}
catch (InvalidDataException) { Check(true, "129 original spans rejected"); }

const int spanBudget = 2304 << 10;
var atBudget = new ProbeRanges(spanBudget + 1, 1, Fetch);
atBudget.Seed([Block(0, spanBudget)]);
Check(atBudget.Snapshot().Single().Data.Length == spanBudget, "2304 KiB original bytes accepted");
try
{
    new ProbeRanges(spanBudget + 1, 1, Fetch).Seed([Block(0, spanBudget), Block(spanBudget, 1)]);
    throw new Exception("seed over byte budget accepted");
}
catch (InvalidDataException) { Check(true, "2304 KiB plus one byte rejected"); }

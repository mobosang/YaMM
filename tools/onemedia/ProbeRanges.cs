internal sealed record CachedChunk(long Start, byte[] Data)
{
    public long End => Start + Data.Length;
}

internal enum ChunkCoverage { Invalid, Sparse, Complete }

// One cache per probe. Reserve each gap before starting I/O so concurrent
// readers share the same download and charge its bytes to the budget once.
internal sealed class ProbeRanges(long size, long budget, Func<long, int, CancellationToken, Task<byte[]>> fetch)
{
    internal const int MaxSpans = 128;
    internal const int HeadBytes = 256 << 10;
    internal const int MaxSpanBytes = HeadBytes + (2 << 20);
    private const int SmallReadCoalesceBytes = 16 << 10;
    private sealed record Reservation(long Start, long End, Lazy<Task<byte[]>> Download);
    private readonly List<Reservation> ranges = [];
    private long requested;
    public bool BudgetExceeded { get; private set; }

    // Called before the demuxer starts. Only original, content-bound bytes
    // participate in reads. Locally supplied spans never use the CDN budget.
    public void Seed(CachedChunk[] chunks)
    {
        if (ranges.Count != 0 || chunks.Length > MaxSpans ||
            Coverage(chunks, size) == ChunkCoverage.Invalid ||
            chunks.Sum(c => c.Data.LongLength) > MaxSpanBytes)
            throw new InvalidDataException();
        foreach (var chunk in chunks)
        {
            var ready = new Lazy<Task<byte[]>>(() => Task.FromResult(chunk.Data));
            _ = ready.Value;
            ranges.Add(new(chunk.Start, chunk.End, ready));
        }
    }

    private Reservation Reserve(long cursor, long targetEnd, CancellationToken ct)
    {
        lock (ranges)
        {
            int index = 0;
            while (index < ranges.Count && ranges[index].End <= cursor)
                index++;
            if (index < ranges.Count && ranges[index].Start <= cursor)
                return ranges[index];

            long boundary = index < ranges.Count ? ranges[index].Start : size;
            long required = Math.Min(targetEnd, boundary) - cursor;
            long remaining = budget - requested;
            if (required > remaining)
            {
                BudgetExceeded = true;
                throw new IOException();
            }
            // Coalesce short reads without crossing the next cached or in-flight range.
            int length = (int)Math.Min(Math.Max(required, SmallReadCoalesceBytes),
                                       Math.Min(remaining, boundary - cursor));
            var reserved = new Reservation(cursor, cursor + length, new(() => fetch(cursor, length, ct)));
            ranges.Insert(index, reserved);
            requested += length;
            return reserved;
        }
    }

    public async ValueTask<int> ReadAsync(long offset, Memory<byte> buffer, CancellationToken ct)
    {
        if (offset < 0) throw new IOException();
        int count = (int)Math.Min(Math.Max(0, size - offset), buffer.Length);
        int filled = 0;
        while (filled < count)
        {
            ct.ThrowIfCancellationRequested();
            long cursor = offset + filled;
            var range = Reserve(cursor, offset + count, ct);
            // Start or join the read outside the lock. Disjoint reads remain independent.
            byte[] data;
            try
            {
                data = await range.Download.Value;
                if (data.LongLength != range.End - range.Start)
                    throw new EndOfStreamException();
            }
            catch
            {
                // A later request can retry, but the original budget charge remains.
                lock (ranges) ranges.Remove(range);
                throw;
            }
            int skip = (int)(cursor - range.Start);
            int available = Math.Min(data.Length - skip, count - filled);
            data.AsMemory(skip, available).CopyTo(buffer.Slice(filled, available));
            filled += available;
        }
        return count;
    }

    public List<CachedChunk> Snapshot()
    {
        lock (ranges)
        {
            // A failed optional metadata read is not proof of any bytes.
            var chunks = new List<CachedChunk>(ranges.Count);
            foreach (var range in ranges)
            {
                if (!range.Download.IsValueCreated || !range.Download.Value.IsCompletedSuccessfully)
                    continue;
                var data = range.Download.Value.Result;
                if (data.LongLength == range.End - range.Start)
                    chunks.Add(new CachedChunk(range.Start, data));
            }
            return chunks;
        }
    }

    public static ChunkCoverage Coverage(IReadOnlyList<CachedChunk> chunks, long size)
    {
        long end = 0;
        bool gap = false;
        foreach (var chunk in chunks)
        {
            if (chunk.Start < end || chunk.Data.Length == 0 || chunk.Data.LongLength > size - chunk.Start)
                return ChunkCoverage.Invalid;
            gap |= chunk.Start != end;
            end = chunk.End;
        }
        return !gap && end == size && size > 0 ? ChunkCoverage.Complete : ChunkCoverage.Sparse;
    }
}

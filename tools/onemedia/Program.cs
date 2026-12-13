using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using RecursiveAI.OneMedia;
using RecursiveAI.OneMedia.Codecs;
using RecursiveAI.OneMedia.IsoBmff;
using RecursiveAI.OneMedia.Matroska;
using RecursiveAI.OneMedia.Metadata;

using var client = new HttpClient(new SocketsHttpHandler {
    UseProxy = false,
    AllowAutoRedirect = false,
    MaxResponseDrainSize = 0,
    ConnectTimeout = TimeSpan.FromSeconds(8),
    PooledConnectionLifetime = TimeSpan.FromMinutes(2),
    PooledConnectionIdleTimeout = TimeSpan.FromSeconds(45),
});

while (await Console.In.ReadLineAsync() is { } line)
{
    if (string.IsNullOrWhiteSpace(line))
        continue;
    Input? input;
    try
    {
        input = JsonSerializer.Deserialize<Input>(line);
    }
    catch (JsonException)
    {
        Console.WriteLine(JsonSerializer.Serialize(new { state = "failed", bytes = 0L, errorKind = "invalid_input" }));
        await Console.Out.FlushAsync();
        continue;
    }
    if (input is null || input.Size <= 0 || input.Budget <= 0)
    {
        Console.WriteLine(JsonSerializer.Serialize(new { state = "failed", bytes = 0L, errorKind = "invalid_input" }));
        await Console.Out.FlushAsync();
        continue;
    }
    var response = await ProbeOneAsync(client, input);
    Console.WriteLine(response);
    await Console.Out.FlushAsync();
}

static async Task<string> ProbeOneAsync(HttpClient client, Input input)
{
    const int SmallReadCoalesceBytes = 16 * 1024;
    using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(24));
    long bytes = 0;
    long requested = 0;
    var budgetExceeded = false;
    int? lastHttpStatus = null;
    string? errorKind = null;
    var cacheLock = new object();
    // Sorted non-overlapping cached ranges for this probe session (0 duplicate CDN traffic).
    var cache = new List<CachedChunk>();
    using var sendLock = new SemaphoreSlim(1);
    string? validator = null;
    bool consistent = true;

    try
    {
        var source = new RangedMediaSource(input.Size, ReadRange);
        await using var media = await Media.OpenAsync(input.Size, ReadRange, cancellationToken: deadline.Token);
        if (budgetExceeded)
            throw new IOException();
        HashSet<long> chapterTrackIds = [];
        IReadOnlyList<Chapter> chapterList = [];
        var layout = new MatroskaProbeMetadata.StartupLayout();
        Dictionary<long, MatroskaProbeMetadata.VideoColour> containerColours = [];
        try
        {
            if (media.AsyncDemuxer is MatroskaAsyncDemuxer matroska)
            {
                containerColours = await MatroskaProbeMetadata.ReadVideoColoursAsync(
                    source, matroska.Entries, input.Budget, deadline.Token);
                chapterList = await MatroskaProbeMetadata.ReadChaptersAsync(source, input.Budget, layout, deadline.Token);
            }
            else
            {
                var iso = media.AsyncDemuxer as IsoBmffAsyncDemuxer;
                if (iso is not null)
                    chapterTrackIds = await IsoChapterTracks.FindIdsAsync(source, iso.Movie, deadline.Token);

                // Retain native chapter names and times when the library provides them.
                chapterList = (await media.ReadMetadataAsync(deadline.Token)).Chapters;
                if (iso is not null && chapterList.Count == 0 && chapterTrackIds.Count != 0)
                    chapterList = await IsoChapterTracks.ReadChaptersAsync(iso, chapterTrackIds, deadline.Token);
            }
        }
        catch (Exception)
        {
            // Track metadata is already available if optional metadata is
            // malformed or uses the rest of the byte or time budget.
        }
        var chapters = chapterList.Where(ch => ch.Start.IsKnown)
            .Select(ch => new {
                startTicks = ch.Start.ToTicks(TimeSpan.TicksPerSecond, MediaRounding.NearestEven),
                title = ch.Title,
            }).ToArray();

        var tracks = media.Tracks.Select(track => {
            var codec = track.DescribeCodec();
            var containerColour = containerColours.GetValueOrDefault(track.Id);
            var color = codec?.Color is { IsSignalled: true } c
                ? new {
                    primaries = (int?)c.Primaries,
                    transfer = (int?)c.Transfer,
                    matrix = (int?)c.Matrix,
                    fullRange = (bool?)c.FullRange,
                }
                : containerColour is { } stored
                    ? new { primaries = stored.Primaries, transfer = stored.Transfer,
                            matrix = stored.Matrix, fullRange = stored.FullRange }
                    : null;
            return new {
                type = track.Kind.ToString(),
                isChapterTrack = track.Kind == TrackKind.Subtitle && chapterTrackIds.Contains(track.Id),
                codec = track.Codec.ToString(),
                codecTag = string.IsNullOrWhiteSpace(track.CodecTag) ? null : track.CodecTag,
                title = string.IsNullOrWhiteSpace(track.Name) ? null : track.Name,
                width = track.Width,
                height = track.Height,
                fps = track.FrameRate,
                channels = track.Channels,
                sampleRate = track.SampleRate,
                language = track.Language,
                profile = codec?.ProfileName,
                level = codec is { Level: >= 0 } ? (int?)codec.Level : null,
                bitDepth = codec is { BitDepth: > 0 } ? codec.BitDepth : containerColour?.BitDepth,
                chroma = codec is not null && codec.Chroma != ChromaFormat.Unknown ? codec.Chroma.ToString() : null,
                isInterlaced = codec?.IsInterlaced,
                sarWidth = codec is { SarWidth: > 0 } ? (int?)codec.SarWidth : null,
                sarHeight = codec is { SarHeight: > 0 } ? (int?)codec.SarHeight : null,
                bitRate = codec is { BitRate: > 0 } ? (long?)codec.BitRate : null,
                color,
                isDefault = track.Disposition.HasFlag(TrackDisposition.Default),
                isForced = track.Disposition.HasFlag(TrackDisposition.Forced),
                isHearingImpaired = track.Disposition.HasFlag(TrackDisposition.HearingImpaired),
            };
        }).ToArray();

        var result = JsonSerializer.Serialize(new {
            state = "ok",
            bytes,
            container = media.Format,
            ticks = media.Duration?.Ticks,
            tracks,
            chapters,
            mkvLayout = layout.attachmentOffset.HasValue || layout.clusterOffset.HasValue ? layout : null,
        });
        if ((input.ExportRanges || input.AnalyzeLayout) && consistent)
        {
            // Send only bytes already validated by this probe. Keep binary data
            // outside the metadata JSON and out of the shared OM service.
            var output = Console.OpenStandardOutput();
            // A whole-file proof is optional. Never call ReadRange to fill a
            // gap. The receiver rechecks the optical hash before using it.
            if (input.AnalyzeLayout && input.ExportRanges && bytes == input.Size
                && input.Size is >= (2 << 20) and <= (128 << 20)
                && media.AsyncDemuxer is MatroskaAsyncDemuxer && cache.Count > 0 && cache[0].Start == 0
                && cache[^1].End == input.Size)
            {
                Console.WriteLine(JsonSerializer.Serialize(new { packet = "complete", length = input.Size }));
                await Console.Out.FlushAsync();
                foreach (var chunk in cache)
                    await output.WriteAsync(chunk.Data);
                await output.FlushAsync();
            }
            int remaining = 2304 * 1024, packets = 0;
            foreach (var chunk in cache)
            {
                if (remaining == 0 || packets >= 128) break;
                long headEnd = Math.Min(input.Size, 256 * 1024);
                long tailStart = Math.Max(headEnd, input.Size - 16 * 1024 * 1024);
                await ExportAsync(chunk, 0, headEnd);
                if (!input.ExportRanges) continue;
                // Preserve an already-read media prefix, never the intervening fonts.
                if (layout.attachmentBytes >= 8 * 1024 * 1024 && layout.clusterOffset is long first && first < tailStart)
                    await ExportAsync(chunk, first, first + Math.Min(tailStart - first, 256 * 1024));
                await ExportAsync(chunk, tailStart, input.Size);
            }
            async Task ExportAsync(CachedChunk chunk, long low, long high)
            {
                long start = Math.Max(low, chunk.Start);
                if (Math.Min(high, chunk.End) <= start) return;
                int length = (int)Math.Min(remaining, Math.Min(high, chunk.End) - start);
                if (length <= 0 || packets >= 128) return;
                Console.WriteLine(JsonSerializer.Serialize(new { packet = "range", start, length, etag = validator }));
                await Console.Out.FlushAsync();
                await output.WriteAsync(chunk.Data.AsMemory((int)(start - chunk.Start), length));
                await output.FlushAsync();
                remaining -= length;
                packets++;
            }
        }
        return result;
    }
    catch (Exception error)
    {
        var state = budgetExceeded ? "limit" : error is OperationCanceledException ? "timeout" : "failed";
        var kind = budgetExceeded ? "limit" : error is OperationCanceledException ? "timeout" : (errorKind ?? "parse_error");
        return JsonSerializer.Serialize(new { state, bytes, httpStatus = lastHttpStatus, errorKind = kind });
    }

    async ValueTask<int> ReadRange(long offset, Memory<byte> buffer, CancellationToken ct)
    {
        if (offset < 0)
            throw new IOException();
        int count = (int)Math.Min(Math.Max(0, input.Size - offset), buffer.Length);
        if (count == 0)
            return 0;

        int filled = 0;
        long cursor = offset;
        long targetEnd = offset + count;

        while (cursor < targetEnd)
        {
            long gapEnd = targetEnd;
            CachedChunk? hit = null;
            long? nextChunkStart = null;

            lock (cacheLock)
            {
                for (int i = 0; i < cache.Count; i++)
                {
                    var chunk = cache[i];
                    if (chunk.End <= cursor)
                        continue;
                    if (chunk.Start <= cursor)
                    {
                        hit = chunk;
                        break;
                    }
                    nextChunkStart = chunk.Start;
                    if (chunk.Start < gapEnd)
                        gapEnd = chunk.Start;
                    break;
                }
            }

            if (hit is not null)
            {
                int srcOffset = (int)(cursor - hit.Start);
                int available = (int)Math.Min(hit.End - cursor, targetEnd - cursor);
                hit.Data.AsMemory(srcOffset, available).CopyTo(buffer.Slice(filled, available));
                filled += available;
                cursor += available;
                continue;
            }

            long gapLen = gapEnd - cursor;
            long fetchEnd = gapEnd;
            long fetchLen;
            lock (cacheLock)
            {
                long remaining = input.Budget - requested;
                if (gapLen > remaining)
                {
                    budgetExceeded = true;
                    throw new IOException();
                }
                // Coalesce tiny sequential header reads up to 16 KiB to cut HTTP RTTs
                // without overshooting large seeks or exceeding the remaining traffic budget.
                if (gapLen < SmallReadCoalesceBytes)
                {
                    long maxEnd = Math.Min(input.Size, cursor + Math.Min(SmallReadCoalesceBytes, remaining));
                    if (nextChunkStart.HasValue && nextChunkStart.Value < maxEnd)
                        maxEnd = nextChunkStart.Value;
                    fetchEnd = Math.Max(gapEnd, maxEnd);
                }
                fetchLen = fetchEnd - cursor;
                requested += fetchLen;
            }

            var downloaded = await FetchRangeAsync(cursor, (int)fetchLen, ct);
            lock (cacheLock)
            {
                InsertChunk(cache, new CachedChunk(cursor, downloaded));
            }

            int copyLen = (int)Math.Min(downloaded.Length, targetEnd - cursor);
            downloaded.AsMemory(0, copyLen).CopyTo(buffer.Slice(filled, copyLen));
            filled += copyLen;
            cursor += copyLen;
        }

        return filled;
    }

    async Task<byte[]> FetchRangeAsync(long start, int length, CancellationToken ct)
    {
        for (int attempt = 0; attempt < 2; attempt++)
        {
            using var request = new HttpRequestMessage(HttpMethod.Get, input.Url);
            foreach (var (name, value) in input.Headers)
                request.Headers.TryAddWithoutValidation(name, value);
            request.Headers.Range = new RangeHeaderValue(start, start + length - 1);
            request.Headers.AcceptEncoding.ParseAdd("identity");

            using var response = await SendAsync(request, ct);
            lastHttpStatus = (int)response.StatusCode;
            if (attempt == 0 && response.StatusCode is HttpStatusCode.BadGateway
                or HttpStatusCode.ServiceUnavailable or HttpStatusCode.GatewayTimeout)
            {
                await Task.Delay(300, ct);
                continue;
            }
            var range = response.Content.Headers.ContentRange;
            if (response.StatusCode != HttpStatusCode.PartialContent
                || range?.Unit != "bytes" || range.From != start || range.To != start + length - 1
                || range.Length != input.Size || response.Content.Headers.ContentEncoding.Count != 0)
            {
                errorKind = response.StatusCode == HttpStatusCode.PartialContent ? "invalid_range" : "http_error";
                throw new IOException();
            }

            var data = new byte[length];
            var tag = response.Headers.ETag is { IsWeak: false } etag ? etag.Tag : "";
            lock (cacheLock)
            {
                validator ??= tag;
                if (tag != validator) consistent = false;
            }
            await using var stream = await response.Content.ReadAsStreamAsync(ct);
            int delivered = 0;
            while (delivered < length)
            {
                int read = await stream.ReadAsync(data.AsMemory(delivered, length - delivered), ct);
                if (read == 0)
                {
                    errorKind = "eof";
                    throw new EndOfStreamException();
                }
                delivered += read;
                Interlocked.Add(ref bytes, read);
            }
            return data;
        }
        errorKind = "http_error";
        throw new IOException();
    }

    async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
    {
        if (!input.Pace)
            return await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct);
        await sendLock.WaitAsync(ct);
        try
        {
            // Each provider attempt, including retries, needs its own shared slot.
            Console.WriteLine("{\"packet\":\"slot\"}");
            await Console.Out.FlushAsync();
            // Consume exactly one acknowledgement, even when the deadline expires.
            if (await Console.In.ReadLineAsync() != "ok") throw new IOException();
            return await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct);
        }
        finally { sendLock.Release(); }
    }

    static void InsertChunk(List<CachedChunk> list, CachedChunk chunk)
    {
        int idx = 0;
        while (idx < list.Count && list[idx].Start < chunk.Start)
            idx++;
        list.Insert(idx, chunk);
    }
}

sealed record Input(Uri Url, long Size, long Budget, Dictionary<string, string> Headers,
                    bool Pace = false, bool ExportRanges = false, bool AnalyzeLayout = false);
sealed record CachedChunk(long Start, byte[] Data)
{
    public long End => Start + Data.Length;
}

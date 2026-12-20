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
    using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(24));
    long bytes = 0;
    int? lastHttpStatus = null;
    string? errorKind = null;
    var validatorLock = new object();
    using var sendLock = new SemaphoreSlim(1);
    string? validator = input.SeedTag;
    bool consistent = true;
    bool changed = false;
    var link = new Lazy<Task<MediaLink>>(GetLinkAsync);
    var ranges = new ProbeRanges(input.Size, input.Budget, FetchRangeAsync);

    try
    {
        if (input.Seed is { Length: > 0 }) ranges.Seed(input.Seed);
        var source = new RangedMediaSource(input.Size, ranges.ReadAsync);
        await using var media = await Media.OpenAsync(input.Size, ranges.ReadAsync, cancellationToken: deadline.Token);
        if (ranges.BudgetExceeded)
            throw new IOException();
        HashSet<long> chapterTrackIds = [];
        IReadOnlyList<Chapter> chapterList = [];
        var layout = new MatroskaProbeMetadata.StartupLayout();
        bool metadataIncomplete = false;
        Dictionary<long, MatroskaProbeMetadata.VideoColour> containerColours = [];
        try
        {
            if (media.AsyncDemuxer is MatroskaAsyncDemuxer matroska)
            {
                containerColours = await MatroskaProbeMetadata.ReadVideoColoursAsync(
                    source, matroska.Entries, deadline.Token);
                chapterList = await MatroskaProbeMetadata.ReadChaptersAsync(source, layout, deadline.Token);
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
            metadataIncomplete = true;
        }
        // Optional metadata readers may catch an I/O failure. A detected version
        // change invalidates all previously parsed tracks, even on that path.
        if (changed)
            throw new IOException();
        metadataIncomplete |= ranges.BudgetExceeded;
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
            metadataIncomplete,
            mkvLayout = layout.attachmentOffset.HasValue || layout.clusterOffset.HasValue ? layout : null,
        });
        if ((input.ExportRanges || input.AnalyzeLayout) && consistent)
        {
            var cache = ranges.Snapshot();
            var coverage = ProbeRanges.Coverage(cache, input.Size);
            if (coverage == ChunkCoverage.Invalid) return result;
            // Send only bytes already validated by this probe. Keep binary data
            // outside the metadata JSON and out of the shared OM service.
            var output = Console.OpenStandardOutput();
            // ProbeRanges charges only downloaded gaps to Budget. The snapshot
            // also includes validated local seeds. Never read more to fill it.
            if (input.AnalyzeLayout && input.ExportRanges
                && input.Size is >= (2 << 20) and <= (128 << 20)
                && media.AsyncDemuxer is MatroskaAsyncDemuxer && coverage == ChunkCoverage.Complete)
            {
                Console.WriteLine(JsonSerializer.Serialize(new { packet = "complete", length = input.Size, etag = validator }));
                await Console.Out.FlushAsync();
                foreach (var chunk in cache)
                    await output.WriteAsync(chunk.Data);
                await output.FlushAsync();
                // The receiver chooses its ranges from this copy after verification.
                return result;
            }
            foreach (var (start, block) in SelectStartupRanges(cache, input, layout))
            {
                Console.WriteLine(JsonSerializer.Serialize(new { packet = "range", start, length = block.Length, etag = validator }));
                await Console.Out.FlushAsync();
                await output.WriteAsync(block);
                await output.FlushAsync();
            }
        }
        return result;
    }
    catch (Exception error)
    {
        if (changed)
            return JsonSerializer.Serialize(new { state = "failed", bytes, httpStatus = lastHttpStatus, errorKind = "changed" });
        bool budgetExceeded = ranges.BudgetExceeded;
        var state = budgetExceeded ? "limit" : error is OperationCanceledException ? "timeout" : "failed";
        var kind = budgetExceeded ? "limit" : error is OperationCanceledException ? "timeout" : (errorKind ?? "parse_error");
        return JsonSerializer.Serialize(new { state, bytes, httpStatus = lastHttpStatus, errorKind = kind });
    }

    async Task<MediaLink> GetLinkAsync()
    {
        if (input.Url is not null) return new(input.Url, input.Headers);
        // A fully local parse must not resolve a link or reserve a send slot.
        if (!input.Pace || input.Seed is not { Length: > 0 }) throw new InvalidDataException();
        Console.WriteLine("{\"packet\":\"link\"}");
        await Console.Out.FlushAsync();
        return JsonSerializer.Deserialize<MediaLink>(await Console.In.ReadLineAsync() ?? "")
            ?? throw new InvalidDataException();
    }

    async Task<byte[]> FetchRangeAsync(long start, int length, CancellationToken ct)
    {
        var source = await link.Value;
        for (int attempt = 0; attempt < 2; attempt++)
        {
            using var request = new HttpRequestMessage(HttpMethod.Get, source.Url);
            foreach (var (name, value) in source.Headers)
                request.Headers.TryAddWithoutValidation(name, value);
            if (input.SeedTag is { Length: > 0 })
                request.Headers.IfMatch.Add(EntityTagHeaderValue.Parse(input.SeedTag));
            request.Headers.Range = new RangeHeaderValue(start, start + length - 1);
            request.Headers.AcceptEncoding.ParseAdd("identity");

            using var response = await SendAsync(request, ct);
            lastHttpStatus = (int)response.StatusCode;
            if (response.StatusCode == HttpStatusCode.PreconditionFailed && input.SeedTag is { Length: > 0 })
                changed = true;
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
            lock (validatorLock)
            {
                if (tag.Length == 0)
                {
                    // Never assign a later strong validator to untagged downloads.
                    if (input.SeedTag is { Length: > 0 }) changed = true;
                    if (validator is { Length: > 0 }) consistent = false;
                    validator ??= "";
                }
                else
                {
                    if (validator == "") consistent = false;
                    if (validator is { Length: > 0 } && validator != tag) changed = true;
                    validator = tag;
                }
                if (changed) throw new IOException();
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
}

static List<(long Start, ReadOnlyMemory<byte> Data)> SelectStartupRanges(
    List<CachedChunk> cache, Input input, MatroskaProbeMetadata.StartupLayout layout)
{
    int remaining = ProbeRanges.MaxSpanBytes;
    long headEnd = Math.Min(input.Size, ProbeRanges.HeadBytes);
    // Even without playback export, forward the cached fingerprint window.
    // Keep the windows disjoint so a short file is charged only once.
    int tailBytes = input.ExportRanges ? 16 << 20 : 64 << 10;
    long tailFloor = Math.Max(headEnd, input.Size - tailBytes);
    var ranges = new List<(long, ReadOnlyMemory<byte>)>();

    void Keep(CachedChunk chunk, long low, long high, bool fromEnd = false)
    {
        long start = Math.Max(low, chunk.Start), end = Math.Min(high, chunk.End);
        if (start >= end || remaining == 0 || ranges.Count >= ProbeRanges.MaxSpans) return;
        int length = (int)Math.Min(remaining, end - start);
        if (fromEnd) start = end - length;
        ranges.Add((start, chunk.Data.AsMemory((int)(start - chunk.Start), length)));
        remaining -= length;
    }

    foreach (var chunk in cache)
    {
        if (chunk.Start >= tailFloor || ranges.Count >= ProbeRanges.MaxSpans) break;
        Keep(chunk, 0, headEnd);
        if (input.ExportRanges && layout.attachmentBytes >= (8 << 20)
            && layout.clusterOffset is long first && first >= headEnd && first < tailFloor)
            Keep(chunk, first, first + Math.Min(tailFloor - first, ProbeRanges.HeadBytes));
    }
    // The bytes nearest EOF take priority.
    // Select only cached slices, then restore ascending offsets for the receiver.
    int tailIndex = ranges.Count;
    for (int i = cache.Count - 1; i >= 0 && remaining > 0 && ranges.Count < ProbeRanges.MaxSpans; i--)
    {
        if (cache[i].End <= tailFloor) break;
        Keep(cache[i], tailFloor, input.Size, fromEnd: true);
    }
    ranges.Reverse(tailIndex, ranges.Count - tailIndex);
    return ranges;
}

sealed record MediaLink(Uri Url, Dictionary<string, string> Headers);
sealed record Input(Uri? Url, long Size, long Budget, Dictionary<string, string> Headers,
                    bool Pace = false, bool ExportRanges = false, bool AnalyzeLayout = false,
                    CachedChunk[]? Seed = null, string? SeedTag = null);

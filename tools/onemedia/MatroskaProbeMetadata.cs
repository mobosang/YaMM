using System.Text;
using RecursiveAI.OneMedia;
using RecursiveAI.OneMedia.Matroska;
using RecursiveAI.OneMedia.Metadata;

internal static class MatroskaProbeMetadata
{
    private const uint Segment = 0x18538067;
    private const uint SeekHead = 0x114D9B74;
    private const uint Seek = 0x4DBB;
    private const uint SeekId = 0x53AB;
    private const uint SeekPosition = 0x53AC;
    private const uint Cluster = 0x1F43B675;
    private const uint Attachments = 0x1941A469;
    private const uint Chapters = 0x1043A770;
    private const uint EditionEntry = 0x45B9;
    private const uint EditionFlagHidden = 0x45BD;
    private const uint EditionFlagDefault = 0x45DB;
    private const uint ChapterAtom = 0xB6;
    private const uint ChapterTimeStart = 0x91;
    private const uint ChapterFlagHidden = 0x98;
    private const uint ChapterFlagEnabled = 0x4598;
    private const uint ChapterSegmentUuid = 0x6E67;
    private const uint ChapterDisplay = 0x80;
    private const uint ChapString = 0x85;
    private const uint TrackEntry = 0xAE;
    private const uint Video = 0xE0;
    private const uint Colour = 0x55B0;
    private const uint MatrixCoefficients = 0x55B1;
    private const uint BitsPerChannel = 0x55B2;
    private const uint Range = 0x55B9;
    private const uint TransferCharacteristics = 0x55BA;
    private const uint ColourPrimaries = 0x55BB;

    // Observe only top-level Segment headers the chapter walk already visits.
    // A SeekHead may take us straight to chapters. Never guess the next Cluster.
    public sealed class StartupLayout
    {
        public long? attachmentOffset { get; set; }
        public long? attachmentBytes { get; set; }
        public long? attachmentEnd { get; set; }
        public long? clusterOffset { get; set; }
    }

    public static async ValueTask<IReadOnlyList<Chapter>> ReadChaptersAsync(
        IAsyncMediaSource source, StartupLayout layout, CancellationToken ct)
    {
        for (long offset = 0; offset < source.Length;)
        {
            if (await ReadElementAsync(source, offset, source.Length, ct) is not { } element)
                break;
            if (element.Id == Segment)
            {
                // ProbeRanges enforces the network budget only for missing bytes.
                // Parsing locally available tags still has its own allocation limit.
                var maxTagSize = MediaLimits.Default.MaxTagBytes;
                var chapters = await LocateAsync(source, element, maxTagSize, layout, ct);
                if (chapters is { } location)
                {
                    var payload = await ReadPayloadAsync(source, location, maxTagSize, ct)
                        ?? throw new InvalidDataException();
                    return Parse(payload, ct);
                }
                break;
            }
            offset = element.End;
        }
        return [];
    }

    public static async ValueTask<Dictionary<long, VideoColour>> ReadVideoColoursAsync(
        IAsyncMediaSource source, IReadOnlyList<MatroskaTrackEntry> tracks, CancellationToken ct)
    {
        Dictionary<long, VideoColour> colours = [];
        long maxSize = MediaLimits.Default.MaxTagBytes;
        foreach (var track in tracks)
        {
            // The demuxer already read these TrackEntry bytes. Some codecs,
            // including VP9 in WebM, rely on the container for HDR signalling.
            if (track.Video is null || track.Offset < 0 || track.Offset >= source.Length
                || await ReadElementAsync(source, track.Offset, source.Length, ct) is not { Id: TrackEntry } entry
                || await ReadPayloadAsync(source, entry, maxSize, ct) is not { } payload)
                continue;

            var video = Children(payload, 0, payload.Length).FirstOrDefault(e => e.Id == Video);
            var colour = Children(payload, video).FirstOrDefault(e => e.Id == Colour);
            if (colour.Id != Colour)
                continue;

            colours[track.TrackNumber] = new(
                ReadColourValue(payload, colour, ColourPrimaries),
                ReadColourValue(payload, colour, TransferCharacteristics),
                ReadColourValue(payload, colour, MatrixCoefficients),
                ReadColourValue(payload, colour, Range) switch { 1 => false, 2 => true, _ => null },
                ReadColourValue(payload, colour, BitsPerChannel));
        }
        return colours;
    }

    private static int? ReadColourValue(byte[] payload, Element colour, uint id)
    {
        var field = Children(payload, colour).FirstOrDefault(e => e.Id == id);
        return field.Id == id && ReadUnsigned(payload, field) is { } value && value <= byte.MaxValue
            ? (int)value : null;
    }

    private static async ValueTask<Element?> LocateAsync(IAsyncMediaSource source, Element segment, long limit,
        StartupLayout layout, CancellationToken ct)
    {
        var hasSeekHead = false;
        for (long offset = segment.DataOffset; offset < segment.End;)
        {
            if (await ReadElementAsync(source, offset, segment.End, ct) is not { } element)
                break;
            if (element.Id == Cluster)
                layout.clusterOffset ??= offset;
            if (element.Id == Attachments && !element.UnknownSize && layout.clusterOffset is null
                && layout.attachmentOffset is null && element.End > element.DataOffset)
            {
                layout.attachmentOffset = offset;
                layout.attachmentBytes = element.End - element.DataOffset;
                layout.attachmentEnd = element.End;
            }
            if (element.Id == Chapters)
                return element;
            if (element.Id == SeekHead)
            {
                var indexed = await FindInSeekHeadAsync(source, segment, element, limit, ct);
                if (indexed.Chapters is { } chapters)
                    return chapters;
                hasSeekHead |= indexed.Read;
            }
            // The SeekHead covers later metadata. For files without an index,
            // skip sized clusters by their headers and keep the same probe budget.
            if (element.UnknownSize || (element.Id == Cluster && hasSeekHead))
                break;
            offset = element.End;
        }
        return null;
    }

    private static async ValueTask<(Element? Chapters, bool Read)> FindInSeekHeadAsync(
        IAsyncMediaSource source, Element segment, Element initial, long limit, CancellationToken ct)
    {
        Queue<Element> pending = new();
        HashSet<long> visited = new() { initial.DataOffset };
        pending.Enqueue(initial);
        bool read = false;
        while (pending.TryDequeue(out var head))
        {
            if (await ReadPayloadAsync(source, head, limit, ct) is not { } payload)
                continue;
            read = true;
            foreach (var entry in Children(payload, 0, payload.Length))
            {
                ct.ThrowIfCancellationRequested();
                if (entry.Id != Seek)
                    continue;

                ulong? id = null;
                ulong? relative = null;
                foreach (var field in Children(payload, entry))
                {
                    if (field.Id == SeekId)
                        id = ReadUnsigned(payload, field);
                    else if (field.Id == SeekPosition)
                        relative = ReadUnsigned(payload, field);
                }

                if (id is not (Chapters or SeekHead)
                    || relative is not { } pos || pos >= (ulong)(segment.End - segment.DataOffset))
                    continue;
                if (await ReadElementAsync(source, segment.DataOffset + (long)pos, segment.End, ct) is not { } target
                    || target.Id != id)
                    continue;
                if (target.Id == Chapters)
                    return (target, true);
                if (visited.Add(target.DataOffset))
                    pending.Enqueue(target);
            }
        }
        return (null, read);
    }

    private static IReadOnlyList<Chapter> Parse(byte[] payload, CancellationToken ct)
    {
        List<Chapter>? first = null;
        foreach (var edition in Children(payload, 0, payload.Length))
        {
            if (edition.Id != EditionEntry)
                continue;
            if (Children(payload, edition).Any(e => e.Id == EditionFlagHidden && ReadUnsigned(payload, e) == 1))
                continue;

            List<Chapter> chapters = [];
            foreach (var entry in Children(payload, edition))
                if (entry.Id == ChapterAtom)
                    AddChapter(payload, entry, chapters, 1, ct);

            if (chapters.Count == 0)
                continue;
            if (Children(payload, edition).Any(e => e.Id == EditionFlagDefault && ReadUnsigned(payload, e) == 1))
                return chapters;
            first ??= chapters;
        }
        return first ?? [];
    }

    private static void AddChapter(byte[] payload, Element atom, List<Chapter> chapters, int depth, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        if (depth > MediaLimits.Default.MaxStructureDepth)
            return;
        bool hidden = false;
        ulong? start = null;
        string title = "";
        foreach (var field in Children(payload, atom))
        {
            switch (field.Id)
            {
                case ChapterTimeStart:
                    start = ReadUnsigned(payload, field);
                    break;
                case ChapterFlagHidden:
                    hidden = ReadUnsigned(payload, field) == 1;
                    break;
                case ChapterFlagEnabled when ReadUnsigned(payload, field) == 0:
                case ChapterSegmentUuid:
                    // A linked chapter's time is on another segment's timeline.
                    return;
                case ChapterDisplay when title.Length == 0:
                    var name = Children(payload, field).FirstOrDefault(e => e.Id == ChapString);
                    if (name.Id == ChapString)
                        title = Encoding.UTF8.GetString(Payload(payload, name)).TrimEnd('\0');
                    break;
            }
        }

        if (!hidden && start is { } ns && ns <= long.MaxValue)
            chapters.Add(new Chapter(new MediaTime((long)ns, 1_000_000_000), title, ByteRange.None));
        foreach (var child in Children(payload, atom))
            if (child.Id == ChapterAtom)
                AddChapter(payload, child, chapters, depth + 1, ct);
    }

    private static async ValueTask<Element?> ReadElementAsync(IAsyncMediaSource source, long offset, long end, CancellationToken ct)
    {
        var header = new byte[(int)Math.Min(Ebml.MaxIdLength + Ebml.MaxSizeLength, end - offset)];
        int count = await source.ReadAsync(offset, header, ct);
        return ParseHeader(header.AsSpan(0, count), offset, end);
    }

    private static async ValueTask<byte[]?> ReadPayloadAsync(IAsyncMediaSource source, Element element, long maxSize, CancellationToken ct)
    {
        long length = element.End - element.DataOffset;
        if (element.UnknownSize || length > maxSize)
            return null;
        var payload = new byte[(int)length];
        int read = await source.ReadAsync(element.DataOffset, payload, ct);
        return read == length ? payload : null;
    }

    private static IEnumerable<Element> Children(byte[] bytes, Element element) =>
        Children(bytes, (int)element.DataOffset, (int)element.End);

    private static IEnumerable<Element> Children(byte[] bytes, int start, int end)
    {
        for (int offset = start; offset < end;)
        {
            if (ParseHeader(bytes.AsSpan(offset, end - offset), offset, end) is not { UnknownSize: false } element)
                yield break;
            yield return element;
            offset = (int)element.End;
        }
    }

    private static Element? ParseHeader(ReadOnlySpan<byte> header, long offset, long end)
    {
        if (!Ebml.TryReadId(header, out uint id, out int idLength)
            || !Ebml.TryReadSize(header[idLength..], out long size, out int sizeLength))
            return null;
        int headerLength = idLength + sizeLength;
        if (headerLength > end - offset)
            return null;
        long dataOffset = offset + headerLength;
        if (size == Ebml.UnknownSize)
            return new Element(id, dataOffset, end, true);
        return size <= end - dataOffset ? new Element(id, dataOffset, dataOffset + size, false) : null;
    }

    private static ReadOnlySpan<byte> Payload(byte[] bytes, Element element) =>
        bytes.AsSpan((int)element.DataOffset, (int)(element.End - element.DataOffset));

    private static ulong? ReadUnsigned(byte[] bytes, Element element) =>
        Ebml.TryReadUnsigned(Payload(bytes, element), out ulong value) ? value : null;

    private readonly record struct Element(uint Id, long DataOffset, long End, bool UnknownSize);

    public sealed record VideoColour(int? Primaries, int? Transfer, int? Matrix, bool? FullRange, int? BitDepth);
}

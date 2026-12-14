using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using RecursiveAI.OneMedia;
using RecursiveAI.OneMedia.IsoBmff;
using RecursiveAI.OneMedia.Metadata;

internal static class IsoChapterTracks
{
    private static readonly uint Chap = BoxTypes.Make("chap");

    public static async ValueTask<HashSet<long>> FindIdsAsync(IAsyncMediaSource source, IsoMovie movie, CancellationToken ct)
    {
        HashSet<long> trackIds = [];
        // The demuxer has already fetched this movie box into the range cache.
        if (await ReadBoxAsync(source, movie.Range.Offset, movie.Range.Offset + movie.Range.Length, ct, isTopLevel: true) is not { } moov
            || moov.Type != BoxTypes.Moov)
            return trackIds;

        await foreach (var track in ChildrenAsync(source, moov, ct))
        {
            if (track.Type != BoxTypes.Trak)
                continue;
            await foreach (var reference in ChildrenAsync(source, track, ct))
            {
                if (reference.Type != BoxTypes.Tref)
                    continue;
                await foreach (var box in ChildrenAsync(source, reference, ct))
                {
                    if (box.Type != Chap || box.PayloadSize % sizeof(uint) != 0
                        || box.PayloadSize > MediaLimits.Default.MaxTagBytes)
                        continue;
                    var bytes = new byte[(int)box.PayloadSize];
                    int read = await source.ReadAsync(box.PayloadOffset, bytes, ct);
                    if (read != bytes.Length)
                        continue;
                    for (int i = 0; i < bytes.Length; i += sizeof(uint))
                        trackIds.Add(BinaryPrimitives.ReadUInt32BigEndian(bytes.AsSpan(i)));
                }
            }
        }
        return trackIds;
    }

    public static async ValueTask<IReadOnlyList<Chapter>> ReadChaptersAsync(
        IsoBmffAsyncDemuxer demuxer, IReadOnlySet<long> trackIds, CancellationToken ct)
    {
        var chapterTrack = demuxer.Tracks.FirstOrDefault(t => t.Kind == TrackKind.Subtitle && trackIds.Contains(t.Id));
        if (chapterTrack is null)
            return [];

        // QuickTime-only files have no Nero chapter list. Read the referenced
        // text packets and leave video, audio and real subtitle packets disabled.
        foreach (var track in demuxer.Tracks)
            demuxer.SetTrackEnabled(track.Index, track.Index == chapterTrack.Index);

        List<Chapter> chapters = [];
        while (await demuxer.ReadPacketAsync(ct))
        {
            var packet = demuxer.Current;
            if (packet.Info.TrackIndex == chapterTrack.Index
                && packet.Info.Pts.IsKnown
                && (packet.Info.Flags & PacketAttributes.Discard) == 0
                && TimedTextSample.TryParse(packet.Data, out var sample) && sample is not null)
                chapters.Add(new Chapter(packet.Info.Pts, sample.Text, packet.Info.SourceRange));
        }
        return chapters;
    }

    private static async IAsyncEnumerable<BoxHeader> ChildrenAsync(
        IAsyncMediaSource source, BoxHeader parent, [EnumeratorCancellation] CancellationToken ct)
    {
        for (long offset = parent.PayloadOffset; offset < parent.End;)
        {
            if (await ReadBoxAsync(source, offset, parent.End, ct) is not { } child)
                yield break;
            yield return child;
            offset = child.End;
        }
    }

    private static async ValueTask<BoxHeader?> ReadBoxAsync(IAsyncMediaSource source, long offset, long end, CancellationToken ct, bool isTopLevel = false)
    {
        var bytes = new byte[(int)Math.Min(BoxReader.MaxHeaderBytes, end - offset)];
        int read = await source.ReadAsync(offset, bytes, ct);
        return BoxReader.TryParse(bytes.AsSpan(0, read), offset, end, isTopLevel, defects: null, out var box)
            && !box.IsClamped ? box : null;
    }
}

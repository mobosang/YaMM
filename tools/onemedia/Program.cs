using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using RecursiveAI.OneMedia;

var input = JsonSerializer.Deserialize<Input>(await Console.In.ReadToEndAsync())
    ?? throw new ArgumentException("Missing probe input");
using var client = new HttpClient(new SocketsHttpHandler {
    UseProxy = false, AllowAutoRedirect = false, MaxResponseDrainSize = 0,
    ConnectTimeout = TimeSpan.FromSeconds(8),
});
using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(24));
long bytes = 0;
long requested = 0;
var budgetExceeded = false;
var budgetLock = new object();
try
{
    await using var media = await Media.OpenAsync(input.Size, ReadRange, cancellationToken: deadline.Token);
    if (budgetExceeded)
        throw new IOException();
    var tracks = media.Tracks.Select(track => {
        var codec = track.DescribeCodec();
        return new {
            type = track.Kind.ToString(),
            codec = track.Codec.ToString(),
            width = track.Width,
            height = track.Height,
            fps = track.FrameRate,
            channels = track.Channels,
            sampleRate = track.SampleRate,
            language = track.Language,
            profile = codec?.ProfileName,
            bitDepth = codec?.BitDepth,
        };
    }).ToArray();
    Console.WriteLine(JsonSerializer.Serialize(new {
        state = "ok", bytes, container = media.Format, ticks = media.Duration?.Ticks, tracks,
    }));
}
catch (Exception error)
{
    var state = budgetExceeded ? "limit" : error is OperationCanceledException ? "timeout" : "failed";
    Console.WriteLine(JsonSerializer.Serialize(new { state, bytes }));
}

async ValueTask<int> ReadRange(long offset, Memory<byte> buffer, CancellationToken ct)
{
    if (offset < 0) throw new IOException();
    int count = (int)Math.Min(Math.Max(0, input.Size - offset), buffer.Length);
    if (count == 0) return 0;
    lock (budgetLock)
    {
        if (count > input.Budget - requested) {
            budgetExceeded = true;
            throw new IOException();
        }
        requested += count;
    }
    using var request = new HttpRequestMessage(HttpMethod.Get, input.Url);
    foreach (var (name, value) in input.Headers)
        request.Headers.TryAddWithoutValidation(name, value);
    request.Headers.Range = new RangeHeaderValue(offset, offset + count - 1);
    request.Headers.AcceptEncoding.ParseAdd("identity");
    using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct);
    var range = response.Content.Headers.ContentRange;
    if (response.StatusCode != HttpStatusCode.PartialContent
        || range?.Unit != "bytes" || range.From != offset || range.To != offset + count - 1
        || range.Length != input.Size || response.Content.Headers.ContentEncoding.Count != 0)
        throw new IOException();
    await using var stream = await response.Content.ReadAsStreamAsync(ct);
    int delivered = 0;
    while (delivered < count)
    {
        int read = await stream.ReadAsync(buffer[delivered..count], ct);
        if (read == 0) throw new EndOfStreamException();
        delivered += read;
        Interlocked.Add(ref bytes, read);
    }
    return delivered;
}

sealed record Input(Uri Url, long Size, long Budget, Dictionary<string, string> Headers);

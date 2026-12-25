using System.Globalization;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Pz.Connectors.Abstractions;
using Pz.Connectors.Abstractions.Batches;

namespace Pz.Connector.EventHubs;

/// <summary>Pivots received events into the fixed envelope through the ABI's
/// <see cref="ArrowBatchBuilder"/>, so batch buffers come from the pooled native allocator the
/// engine expects. The body is text: UTF-8 decoded strictly (a byte sequence that is not UTF-8 is
/// a refusal naming the event, never a replacement character -- silently altered data is worse
/// than a stopped feed), or base64 when the dataset says so. With declared fields the body is read as JSON
/// into those columns instead, and every other column of the envelope is prefixed with an underscore, since
/// names such as <c>offset</c> and <c>properties</c> belong to the message then.</summary>
internal sealed class EnvelopeBatchBuilder
{
    public static readonly Schema Schema = new(
    [
        new Field("event_hub", StringType.Default, nullable: false),
        new Field("partition", StringType.Default, nullable: false),
        new Field("sequence_number", Int64Type.Default, nullable: false),
        // The offset is what the service reports for the event and it does not promise one: a null
        // lands as null, never as an empty string, which would read as a real position.
        new Field("offset", StringType.Default, nullable: true),
        new Field("enqueued_time", new TimestampType(TimeUnit.Microsecond, "UTC"), nullable: false),
        new Field("partition_key", StringType.Default, nullable: true),
        new Field("body", StringType.Default, nullable: false),
        new Field("properties", StringType.Default, nullable: false),
        new Field("content_type", StringType.Default, nullable: true),
    ], null);

    private const int BodyColumn = 6;

    private static readonly IReadOnlyList<Field> Metadata =
        [.. Schema.FieldsList.Where((_, i) => i != BodyColumn).Select(f => new Field("_" + f.Name, f.DataType, f.IsNullable))];

    public static IEnumerable<string> MetadataNames => Metadata.Select(f => f.Name);

    public static Schema SchemaFor(JsonFields? fields) => fields is null ? Schema : new Schema([.. fields.Columns(), .. Metadata], null);

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private readonly ArrowBatchBuilder _inner;
    private readonly PayloadEncoding _encoding;
    private readonly EventHubsRedactor _redactor;
    private readonly JsonFields? _fields;
    private readonly object?[] _row;

    public EnvelopeBatchBuilder(PayloadEncoding encoding, BatchOptions options, EventHubsRedactor redactor, JsonFields? fields = null)
    {
        var schema = SchemaFor(fields);
        _fields = fields;
        _row = new object?[schema.FieldsList.Count];
        _inner = new ArrowBatchBuilder(schema, options.TargetBatchBytes, maxRowsPerBatch: options.MaxRowsPerBatch);
        _encoding = encoding;
        _redactor = redactor;
    }

    public int PendingRows => _inner.PendingRows;

    // The row cap is enforced by the inner builder and only observed when the caller polls
    // TryTakeBatch -- a batch is never held here, since a RecordBatch owns pooled native buffers
    // that only the caller's dispose (via the engine) can release; queuing one behind this class
    // would put buffers out of the engine's sight. Callers must poll TryTakeBatch after every
    // Append for the split to land at the configured row/byte boundary rather than only at Flush.
    public void Append(string eventHub, string partition, ReceivedEvent e)
    {
        var c = _fields is null ? 0 : AppendFields(_fields, eventHub, partition, e);
        _row[c++] = eventHub;
        _row[c++] = partition;
        _row[c++] = e.SequenceNumber;
        _row[c++] = e.Offset;
        _row[c++] = e.EnqueuedTime.ToUniversalTime();
        _row[c++] = e.PartitionKey;
        if (_fields is null)
        {
            _row[c++] = Decode(e.Body, eventHub, partition, e.SequenceNumber);
        }

        _row[c++] = PropertiesToJson(e.Properties);
        _row[c] = e.ContentType;
        _inner.AppendRow(_row);
    }

    /// <summary>The declared fields, and the count of columns they filled.</summary>
    private int AppendFields(JsonFields fields, string eventHub, string partition, ReceivedEvent e)
    {
        var problem = fields.Read(e.Body, _row, 0);
        var next = fields.Fields.Count;
        if (fields.OnInvalid == InvalidMessage.Keep)
        {
            _row[next++] = problem is null ? null : TryUtf8(e.Body) ?? "base64:" + Convert.ToBase64String(e.Body);
        }
        else if (problem is not null)
        {
            throw EventHubsErrors.Fatal(Codes.BodyInvalid,
                $"event hub '{eventHub}' partition {partition} sequence number {e.SequenceNumber}: the event body {problem}; " +
                "fix the type under `fields:`, declare the field as json, or set `on_invalid: keep` to land such events with their text in `_invalid`",
                _redactor);
        }

        return next;
    }

    public bool TryTakeBatch(out RecordBatch? batch) => _inner.TryTakeBatch(out batch);

    public RecordBatch? Flush() => _inner.Flush();

    public static string PropertiesToJson(IReadOnlyList<KeyValuePair<string, object?>> properties)
    {
        if (properties.Count == 0)
        {
            return "{}";
        }

        var buffer = new MemoryStream();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            foreach (var (name, value) in properties)
            {
                writer.WritePropertyName(name);
                WriteValue(writer, value);
            }

            writer.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.ToArray());

        static void WriteValue(Utf8JsonWriter writer, object? value)
        {
            switch (value)
            {
                case null:
                    writer.WriteNullValue();
                    break;
                case string s:
                    writer.WriteStringValue(s);
                    break;
                case bool b:
                    writer.WriteBooleanValue(b);
                    break;
                case sbyte or byte or short or ushort or int or uint or long:
                    writer.WriteNumberValue(Convert.ToInt64(value, CultureInfo.InvariantCulture));
                    break;
                case ulong ul:
                    writer.WriteNumberValue(ul);
                    break;
                case float f:
                    if (float.IsFinite(f)) writer.WriteNumberValue(f); else writer.WriteNullValue();
                    break;
                case double d:
                    if (double.IsFinite(d)) writer.WriteNumberValue(d); else writer.WriteNullValue();
                    break;
                case decimal dec:
                    writer.WriteNumberValue(dec);
                    break;
                case DateTime dt:
                    writer.WriteStringValue(dt.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'", CultureInfo.InvariantCulture));
                    break;
                case DateTimeOffset dto:
                    writer.WriteStringValue(dto.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'", CultureInfo.InvariantCulture));
                    break;
                case byte[] bytes:
                    writer.WriteStringValue(Convert.ToBase64String(bytes));
                    break;
                case ArraySegment<byte> segment:
                    writer.WriteStringValue(Convert.ToBase64String(segment));
                    break;
                case Guid or Uri or TimeSpan or char:
                    writer.WriteStringValue(Convert.ToString(value, CultureInfo.InvariantCulture));
                    break;
                default:
                    writer.WriteStringValue(Convert.ToString(value, CultureInfo.InvariantCulture) ?? "");
                    break;
            }
        }
    }

    private string Decode(byte[] bytes, string eventHub, string partition, long sequenceNumber)
    {
        if (_encoding == PayloadEncoding.Base64)
        {
            return Convert.ToBase64String(bytes);
        }

        return TryUtf8(bytes) ?? throw EventHubsErrors.Fatal(Codes.BodyNotUtf8,
            $"event hub '{eventHub}' partition {partition} sequence number {sequenceNumber}: the event body is not valid UTF-8; " +
            "set `encoding: base64` on the dataset to land raw bytes as base64 text", _redactor);
    }

    private static string? TryUtf8(byte[] bytes)
    {
        try
        {
            return StrictUtf8.GetString(bytes);
        }
        catch (DecoderFallbackException)
        {
            return null;
        }
    }
}

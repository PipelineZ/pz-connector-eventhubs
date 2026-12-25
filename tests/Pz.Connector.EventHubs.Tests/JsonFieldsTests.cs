using Apache.Arrow;
using Apache.Arrow.Types;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.EventHubs.Tests;

public sealed class JsonFieldsTests
{
    private static ReceivedEvent Ev(string body) => new(5, "o5", new(2026, 9, 13, 10, 0, 0, TimeSpan.Zero), "k", System.Text.Encoding.UTF8.GetBytes(body), null, []);

    private static (EventHubsDatasetConfig? Config, List<string> Errors) Parse(object? fields, params (string Key, object? Value)[] more)
    {
        var options = more.ToDictionary(o => o.Key, o => o.Value);
        options["fields"] = fields;
        var errors = new List<string>();
        return (EventHubsDatasetConfig.Parse(new DatasetSpec("events", "orders", options), errors), errors);
    }

    private static RecordBatch Read(Dictionary<string, object?> fields, string? onInvalid, params string[] bodies)
    {
        var config = Parse(fields, ("on_invalid", onInvalid)).Config!;
        var builder = new EnvelopeBatchBuilder(config.Encoding, new BatchOptions(), EventHubsRedactor.None, config.Fields);
        foreach (var body in bodies)
        {
            builder.Append("h", "1", Ev(body));
        }

        return builder.Flush()!;
    }

    [Fact]
    public void Declared_fields_come_first_and_the_metadata_follows_with_underscores()
    {
        using var batch = Read(new() { ["offset"] = "bigint", ["customer.name"] = "varchar" }, null, """{"offset":7,"customer":{"name":"ann"},"other":1}""");

        Assert.Equal(["offset", "customer.name", "_event_hub", "_partition", "_sequence_number", "_offset", "_enqueued_time", "_partition_key", "_properties", "_content_type"],
            batch.Schema.FieldsList.Select(f => f.Name));
        Assert.Equal(7, ((Int64Array)batch.Column(0)).GetValue(0));
        Assert.Equal("ann", ((StringArray)batch.Column(1)).GetString(0));
        Assert.Equal("1", ((StringArray)batch.Column("_partition")).GetString(0));
        Assert.Equal(5, ((Int64Array)batch.Column("_sequence_number")).GetValue(0));
        Assert.Equal("o5", ((StringArray)batch.Column("_offset")).GetString(0));
        Assert.Equal("{}", ((StringArray)batch.Column("_properties")).GetString(0));
    }

    [Fact]
    public void Every_type_reads_and_missing_null_and_empty_are_null()
    {
        var fields = new Dictionary<string, object?>
        {
            ["i"] = "int", ["d"] = "double", ["m"] = "decimal", ["b"] = "boolean", ["day"] = "date", ["at"] = "timestamp",
            ["tags"] = "varchar[]", ["who"] = "struct(name varchar, age int)", ["raw"] = "json",
        };
        using var batch = Read(fields, null,
            """{"i":1,"d":1.5,"m":12.340000001,"b":true,"day":"2026-01-02","at":"2026-01-02T03:04:05+02:00","tags":["a",null],"who":{"name":"x"},"raw":{"z":[1]}}""",
            """{"i":null}""", "", "null");

        Assert.Equal(1, ((Int32Array)batch.Column(0)).GetValue(0));
        Assert.Equal("12.340000001", ((Decimal128Array)batch.Column(2)).GetString(0));
        Assert.Equal(new DateOnly(2026, 1, 2), ((Date32Array)batch.Column(4)).GetDateOnly(0));
        Assert.Equal(new DateTimeOffset(2026, 1, 2, 1, 4, 5, TimeSpan.Zero), ((TimestampArray)batch.Column(5)).GetTimestamp(0));
        Assert.IsType<ListType>(batch.Column(6).Data.DataType);
        Assert.Equal("""{"z":[1]}""", ((StringArray)batch.Column(8)).GetString(0));
        for (var c = 0; c < fields.Count; c++)
        {
            Assert.All([1, 2, 3], row => Assert.True(batch.Column(c).IsNull(row)));
        }
    }

    [Theory]
    [InlineData("secret not json", "is not valid JSON")]
    [InlineData("[1]", "is a JSON array, not an object")]
    [InlineData("""{"n":"secret"}""", "field 'n' that is not a bigint")]
    [InlineData("""{"n":1.5}""", "field 'n' that is not a bigint")]
    [InlineData("""{"m":0.1234567891}""", "field 'm' that is not a decimal(38,9)")]
    [InlineData("""{"m":12345678901234567890123456789012345678}""", "field 'm' that is not a decimal(38,9)")]
    public void A_message_that_does_not_fit_fails_naming_the_event_and_never_the_value(string body, string why)
    {
        var ex = Assert.Throws<PzConnectorException>(() => Read(new() { ["n"] = "bigint", ["m"] = "decimal" }, null, body));
        Assert.StartsWith("PZEH0208: eventhubs: event hub 'h' partition 1 sequence number 5: the event body", ex.Message);
        Assert.Contains(why, ex.Message);
        Assert.DoesNotContain("secret", ex.Message);
        Assert.False(ex.IsTransient);
    }

    [Fact]
    public void Keep_lands_a_bad_message_as_text_with_every_field_null()
    {
        using var batch = Read(new() { ["a"] = "bigint", ["b"] = "bigint" }, "keep", """{"a":1,"b":"x"}""", """{"a":2,"b":3}""");
        var invalid = (StringArray)batch.Column("_invalid");
        Assert.Equal("""{"a":1,"b":"x"}""", invalid.GetString(0));
        Assert.True(batch.Column("a").IsNull(0));
        Assert.True(invalid.IsNull(1));
        Assert.Equal(2, ((Int64Array)batch.Column("a")).GetValue(1));
    }

    [Theory]
    [InlineData("int[3]", "[1,2]")]
    [InlineData("int[2][]", "[[1,2],[1]]")]
    [InlineData("decimal[]", "[1,0.1234567891]")]
    [InlineData("struct(a decimal)", "{\"a\":0.1234567891}")]
    [InlineData("map(varchar, decimal)", "{\"k\":0.1234567891}")]
    [InlineData("map(decimal, int)", "{\"0.1234567891\":1}")]
    [InlineData("decimal[]", "[12345678901234567890123456789012345678]")]
    public void What_the_batch_builder_would_refuse_inside_a_nested_value_is_kept_too(string type, string value)
    {
        var body = "{\"n\":" + value + "}";
        using var batch = Read(new() { ["n"] = type }, "keep", body);
        Assert.Equal(body, ((StringArray)batch.Column("_invalid")).GetString(0));
        Assert.True(batch.Column("n").IsNull(0));
    }

    [Fact]
    public void Options_that_cannot_work_are_refused_at_once()
    {
        Assert.Contains("must be a mapping", Assert.Single(Parse("order_id").Errors));
        Assert.Contains("at least one", Assert.Single(Parse(new Dictionary<string, object?>()).Errors));
        Assert.Contains("'a' has type 'blob'", Assert.Single(Parse(new Dictionary<string, object?> { ["a"] = "blob" }).Errors));
        Assert.Contains("'_offset' is declared twice, or is a name", Assert.Single(Parse(new Dictionary<string, object?> { ["_offset"] = "int" }).Errors));
        Assert.Contains("remove 'encoding: base64'", Assert.Single(Parse(new Dictionary<string, object?> { ["a"] = "int" }, ("encoding", "base64")).Errors));
        Assert.Contains("must be fail or keep", Assert.Single(Parse(new Dictionary<string, object?> { ["a"] = "int" }, ("on_invalid", "skip")).Errors));
        Assert.Contains("'on_invalid' needs 'fields'", Assert.Single(Parse(null, ("on_invalid", "keep")).Errors));
    }
}

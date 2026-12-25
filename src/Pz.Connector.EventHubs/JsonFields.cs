using System.Data.SqlTypes;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Pz.Connectors.Abstractions.Formats;

namespace Pz.Connector.EventHubs;

/// <summary>What happens to a message that is not JSON or does not fit the declared fields.</summary>
internal enum InvalidMessage { Fail, Keep }

/// <summary>One declared column: its name is its path inside the message. <see cref="Json"/> takes any
/// value as its raw JSON text.</summary>
internal sealed record JsonField(string Name, string[] Path, IArrowType Type, bool Json);

/// <summary>The typed columns a JSON message is read into, from <c>fields:</c>. Conversion follows pz's own
/// <c>columns:</c> contract (<see cref="ColumnContractType"/>): nothing is stringified or rounded to make it
/// fit. A missing field, or a path that meets something other than an object, is null.</summary>
internal sealed class JsonFields(IReadOnlyList<JsonField> fields, InvalidMessage onInvalid)
{
    /// <summary>The raw text of a message that did not fit, present only with <c>on_invalid: keep</c>.</summary>
    public const string InvalidColumn = "_invalid";

    public IReadOnlyList<JsonField> Fields => fields;

    public InvalidMessage OnInvalid => onInvalid;

    public IEnumerable<Field> Columns()
    {
        foreach (var field in fields)
        {
            yield return new Field(field.Name, field.Type, nullable: true);
        }

        if (onInvalid == InvalidMessage.Keep)
        {
            yield return new Field(InvalidColumn, StringType.Default, nullable: true);
        }
    }

    /// <summary>Fills <paramref name="row"/> from <paramref name="at"/> on. Returns what is wrong with the
    /// message, naming a field but never a value, or null. On a problem every field is left null: half a
    /// message is not a row.</summary>
    public string? Read(ReadOnlyMemory<byte> message, object?[] row, int at)
    {
        System.Array.Clear(row, at, fields.Count);
        if (message.Length == 0)
        {
            return null;
        }

        JsonDocument document;
        try
        {
            document = JsonDocument.Parse(message);
        }
        catch (JsonException)
        {
            return "is not valid JSON";
        }

        using (document)
        {
            if (document.RootElement.ValueKind == JsonValueKind.Null)
            {
                return null;
            }

            if (document.RootElement.ValueKind != JsonValueKind.Object)
            {
                return $"is a JSON {document.RootElement.ValueKind.ToString().ToLowerInvariant()}, not an object";
            }

            for (var i = 0; i < fields.Count; i++)
            {
                try
                {
                    row[at + i] = Value(fields[i], document.RootElement);
                }
                catch (Exception ex) when (ex is InvalidOperationException or FormatException or OverflowException or ArgumentException)
                {
                    System.Array.Clear(row, at, fields.Count);
                    return $"holds a value in field '{fields[i].Name}' that is not a {ColumnContractType.ToDuckDbName(fields[i].Type).ToLowerInvariant()}";
                }
            }
        }

        return null;
    }

    /// <summary>The value as the batch builder will take it, at every depth. The builder refuses a decimal
    /// with too many digits and a fixed-size list of another length, and by then it is too late to say which
    /// message it was, or to keep it.</summary>
    private static object? Fit(object? value, IArrowType type) => (value, type) switch
    {
        (null, _) => null,
        (decimal d, _) => decimal.Round(d, 9) == d ? d : throw new OverflowException(),
        (SqlDecimal d, _) => Exact(d),
        (List<object?> items, FixedSizeListType list) => items.Count == list.ListSize
            ? items.ConvertAll(item => Fit(item, list.ValueDataType)) : throw new FormatException(),
        (List<object?> items, ListType list) => items.ConvertAll(item => Fit(item, list.ValueDataType)),
        (Dictionary<string, object?> row, StructType fields) => fields.Fields.ToDictionary(f => f.Name, f => Fit(row[f.Name], f.DataType), StringComparer.Ordinal),
        (Dictionary<object, object?> entries, MapType map) => entries.ToDictionary(
            e => Fit(e.Key, map.KeyField.DataType)!, e => Fit(e.Value, map.ValueField.DataType)),
        _ => value,
    };

    /// <summary>A long decimal at the column's own scale, or a refusal when that would lose a digit.</summary>
    private static SqlDecimal Exact(SqlDecimal value)
    {
        try
        {
            var scaled = SqlDecimal.ConvertToPrecScale(value, 38, 9);
            return (scaled == value).IsTrue ? scaled : throw new OverflowException();
        }
        catch (SqlTypeException)
        {
            throw new OverflowException();
        }
    }

    private static object? Value(JsonField field, JsonElement element)
    {
        foreach (var segment in field.Path)
        {
            if (element.ValueKind != JsonValueKind.Object || !element.TryGetProperty(segment, out element))
            {
                return null;
            }
        }

        if (element.ValueKind == JsonValueKind.Null)
        {
            return null;
        }

        if (field.Json)
        {
            return element.GetRawText();
        }

        return Fit(ColumnContractType.ValueFromJson(element, field.Type), field.Type);
    }

    /// <summary><paramref name="reserved"/> are the connector's own column names beside the fields.</summary>
    public static JsonFields? Parse(object? fieldsRaw, object? onInvalidRaw, IEnumerable<string> reserved, string prefix, List<string> errors)
    {
        var start = errors.Count;
        var onInvalid = InvalidMessage.Fail;
        switch (onInvalidRaw?.ToString())
        {
            case null or "fail":
                break;
            case "keep":
                onInvalid = InvalidMessage.Keep;
                break;
            case var other:
                errors.Add($"{prefix}: 'on_invalid' must be fail or keep; got '{other}'");
                break;
        }

        if (fieldsRaw is null)
        {
            if (onInvalidRaw is not null)
            {
                errors.Add($"{prefix}: 'on_invalid' needs 'fields'");
            }

            return null;
        }

        if (fieldsRaw is not IEnumerable<KeyValuePair<string, object?>> map)
        {
            errors.Add($"{prefix}: 'fields' must be a mapping of field path to type ({ColumnContractType.Syntax}, or json)");
            return null;
        }

        var taken = new HashSet<string>(reserved.Append(InvalidColumn), StringComparer.OrdinalIgnoreCase);
        var fields = new List<JsonField>();
        foreach (var (name, typeRaw) in map)
        {
            var typeText = typeRaw?.ToString()?.Trim() ?? "";
            var json = typeText == "json";
            IArrowType? type = StringType.Default;
            string? why = null;
            if (string.IsNullOrEmpty(name) || name.Split('.').Any(s => s.Length == 0))
            {
                errors.Add($"{prefix}: 'fields' has an empty field path");
            }
            else if (!taken.Add(name))
            {
                errors.Add($"{prefix}: field '{name}' is declared twice, or is a name the connector uses itself");
            }
            else if (!json && !ColumnContractType.TryParse(typeText, out type, out why))
            {
                errors.Add($"{prefix}: field '{name}' has type '{typeText}', which is not valid ({why}); types are {ColumnContractType.Syntax}, or json");
            }
            else
            {
                fields.Add(new JsonField(name, name.Split('.'), type!, json));
            }
        }

        if (fields.Count == 0 && errors.Count == start)
        {
            errors.Add($"{prefix}: 'fields' must declare at least one field");
        }

        return errors.Count == start ? new JsonFields(fields, onInvalid) : null;
    }
}

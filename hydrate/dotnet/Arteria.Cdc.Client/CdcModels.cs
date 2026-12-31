using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Arteria.Cdc;

[JsonConverter(typeof(CdcOpJsonConverter))]
public enum CdcOp
{
    Create,
    Update,
    Delete,
    Snapshot,
    Truncate,
}

public enum CdcPositionKind
{
    SqlServer,
    MongoDb,
    Postgres,
    MariaDb,
}

public enum CdcValueKind
{
    Null,
    Bool,
    Int,
    UInt,
    Decimal,
    Timestamp,
    Uuid,
    ObjectId,
    Bytes,
    Text,
    Document,
    ToastUnchanged,
}

public sealed class CdcPosition
{
    public CdcPositionKind Kind { get; init; }
    public string? Lsn { get; init; }
    public string? Seqval { get; init; }
    public string? ResumeToken { get; init; }
    public ulong OperationTimeMs { get; init; }
    public ulong PostgresLsn { get; init; }
    public string? Gtid { get; init; }
}

public sealed class CdcColumnSchema
{
    public string Name { get; init; } = "";
    public string TypeName { get; init; } = "";
    public bool Nullable { get; init; } = true;
    public bool PrimaryKey { get; init; }
    public uint Ordinal { get; init; }
}

public sealed class CdcValue
{
    public CdcValueKind Kind { get; init; }
    public bool BoolValue { get; init; }
    public long Int64Value { get; init; }
    public ulong UInt64Value { get; init; }
    public string? TextValue { get; init; }

    public object? ToNatural() => Kind switch
    {
        CdcValueKind.Null or CdcValueKind.ToastUnchanged => null,
        CdcValueKind.Bool => BoolValue,
        CdcValueKind.Int => Int64Value,
        CdcValueKind.UInt => UInt64Value,
        _ => TextValue,
    };
}

public sealed class ChangeRecord
{
    public string Source { get; init; } = "";
    public string Table { get; init; } = "";
    public CdcOp Op { get; init; }
    public string Key { get; init; } = "";
    public CdcPosition Position { get; init; } = new();
    public IReadOnlyList<CdcColumnSchema> Schema { get; init; } = Array.Empty<CdcColumnSchema>();
    public IReadOnlyList<CdcValue>? Before { get; init; }
    public IReadOnlyList<CdcValue>? After { get; init; }
    public ulong TsMs { get; init; }

    /// <summary>Builds a column-name to natural-value map for the before or after image.</summary>
    public IReadOnlyDictionary<string, object?> Row(bool after)
    {
        var values = after ? After : Before;
        var row = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (values is null)
        {
            return row;
        }
        for (var i = 0; i < Schema.Count && i < values.Count; i++)
        {
            row[Schema[i].Name] = values[i].ToNatural();
        }
        return row;
    }

    private static readonly JsonSerializerOptions DefaultRowJsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
    };

    /// <summary>Deserializes the before or after image into a typed row using column names.</summary>
    public T? DecodeRow<T>(bool after, JsonSerializerOptions? options = null)
    {
        var values = after ? After : Before;
        if (values is null)
        {
            return default;
        }
        var row = Row(after);
        var opts = options is null
            ? DefaultRowJsonOptions
            : options.PropertyNameCaseInsensitive
                ? options
                : new JsonSerializerOptions(options) { PropertyNameCaseInsensitive = true };
        var json = JsonSerializer.SerializeToUtf8Bytes(row, opts);
        return JsonSerializer.Deserialize<T>(json, opts);
    }
}

public enum CdcPayloadMode
{
    Inline,
    Ref,
}

public sealed class CdcPayload
{
    public CdcPayloadMode Mode { get; init; }
    public string? Blob { get; init; }
    public string? Key { get; init; }
    public string? Sha256 { get; init; }
    public ulong UncompressedLen { get; init; }
    public ulong CompressedLen { get; init; }
    public bool Chunked { get; init; }
    public int ChunkCount { get; init; }
}

public sealed class CdcEnvelope
{
    public int V { get; init; }
    public string Source { get; init; } = "";
    public string Table { get; init; } = "";
    public CdcOp Op { get; init; }
    public string Key { get; init; } = "";
    public string EventId { get; init; } = "";
    public CdcPayload Payload { get; init; } = new();

    public string Json() => CdcJson.SerializeEnvelope(this);
}

public sealed class HydratedChange
{
    public required CdcEnvelope Envelope { get; init; }
    public required ChangeRecord Record { get; init; }
    public required byte[] Utf8Json { get; init; }
    public string Json => Encoding.UTF8.GetString(Utf8Json);

    public CdcChange<T> ToChange<T>()
    {
        var after = Record.After is null ? default : Record.DecodeRow<T>(true);
        var before = Record.Before is null ? default : Record.DecodeRow<T>(false);
        return new CdcChange<T>
        {
            Source = Record.Source,
            Table = Record.Table,
            Op = Record.Op,
            Key = Record.Key,
            EventId = Envelope.EventId,
            TsMs = Record.TsMs,
            Before = before,
            After = after,
        };
    }
}

/// <summary>The hydrated, typed CDC message dispatched by <c>Arteria.Cdc.Wolverine</c>.</summary>
public sealed class CdcChange<T>
{
    [JsonPropertyName("source")]
    public string Source { get; init; } = "";

    [JsonPropertyName("table")]
    public string Table { get; init; } = "";

    [JsonPropertyName("op")]
    public CdcOp Op { get; init; }

    [JsonPropertyName("key")]
    public string Key { get; init; } = "";

    [JsonPropertyName("eventId")]
    public string EventId { get; init; } = "";

    [JsonPropertyName("tsMs")]
    public ulong TsMs { get; init; }

    [JsonPropertyName("before")]
    public T? Before { get; init; }

    [JsonPropertyName("after")]
    public T? After { get; init; }
}

public static class CdcOps
{
    public static string ToWire(CdcOp op) => op switch
    {
        CdcOp.Create => "c",
        CdcOp.Update => "u",
        CdcOp.Delete => "d",
        CdcOp.Snapshot => "r",
        CdcOp.Truncate => "t",
        _ => throw new ArgumentOutOfRangeException(nameof(op)),
    };

    public static CdcOp Parse(string value) => value switch
    {
        "c" => CdcOp.Create,
        "u" => CdcOp.Update,
        "d" => CdcOp.Delete,
        "r" => CdcOp.Snapshot,
        "t" => CdcOp.Truncate,
        _ => throw new CdcFormatException($"unknown CDC operation '{value}'"),
    };
}

public sealed class CdcOpJsonConverter : JsonConverter<CdcOp>
{
    public override CdcOp Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType == JsonTokenType.String)
        {
            var s = reader.GetString() ?? "";
            if (s.Length == 1)
            {
                return CdcOps.Parse(s);
            }
            if (Enum.TryParse<CdcOp>(s, ignoreCase: true, out var op))
            {
                return op;
            }
        }
        throw new JsonException("expected a CDC op code (c, u, d, r, t)");
    }

    public override void Write(Utf8JsonWriter writer, CdcOp value, JsonSerializerOptions options)
    {
        writer.WriteStringValue(CdcOps.ToWire(value));
    }
}

public static class CdcJson
{
    public static readonly JsonSerializerOptions Options = CreateOptions();

    private static JsonSerializerOptions CreateOptions()
    {
        var options = new JsonSerializerOptions(JsonSerializerDefaults.Web)
        {
            PropertyNameCaseInsensitive = true,
        };
        options.Converters.Add(new CdcOpJsonConverter());
        return options;
    }

    public static CdcEnvelope ParseEnvelope(byte[] body)
    {
        try
        {
            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
            {
                throw new CdcFormatException("envelope is not a JSON object");
            }
            var version = RequiredInt(root, "v");
            if (version != 1)
            {
                throw new CdcFormatException($"unsupported envelope version {version}");
            }
            var payloadElement = RequiredProperty(root, "payload");
            if (payloadElement.ValueKind != JsonValueKind.Object)
            {
                throw new CdcFormatException("envelope payload is not an object");
            }
            var modeText = RequiredString(payloadElement, "mode");
            var mode = modeText switch
            {
                "inline" => CdcPayloadMode.Inline,
                "ref" => CdcPayloadMode.Ref,
                _ => throw new CdcFormatException($"unknown payload mode '{modeText}'"),
            };

            var payload = mode == CdcPayloadMode.Inline
                ? new CdcPayload { Mode = mode, Blob = RequiredString(payloadElement, "blob") }
                : new CdcPayload
                {
                    Mode = mode,
                    Key = RequiredString(payloadElement, "key"),
                    Sha256 = RequiredString(payloadElement, "sha256"),
                    UncompressedLen = RequiredUInt64(payloadElement, "uncompressed_len"),
                    CompressedLen = RequiredUInt64(payloadElement, "compressed_len"),
                    Chunked = RequiredBool(payloadElement, "chunked"),
                    ChunkCount = checked((int)RequiredUInt64(payloadElement, "chunk_count")),
                };

            return new CdcEnvelope
            {
                V = version,
                Source = RequiredString(root, "source"),
                Table = RequiredString(root, "table"),
                Op = CdcOps.Parse(RequiredString(root, "op")),
                Key = RequiredString(root, "key"),
                EventId = RequiredString(root, "event_id"),
                Payload = payload,
            };
        }
        catch (JsonException e)
        {
            throw new CdcFormatException($"invalid envelope JSON: {e.Message}", e);
        }
        catch (OverflowException e)
        {
            throw new CdcFormatException("envelope number is out of range", e);
        }
    }

    public static CdcEnvelope ParseEnvelope(string json) => ParseEnvelope(Encoding.UTF8.GetBytes(json));

    public static string SerializeEnvelope(CdcEnvelope envelope)
    {
        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream))
        {
            writer.WriteStartObject();
            writer.WriteNumber("v", envelope.V);
            writer.WriteString("source", envelope.Source);
            writer.WriteString("table", envelope.Table);
            writer.WriteString("op", CdcOps.ToWire(envelope.Op));
            writer.WriteString("key", envelope.Key);
            writer.WriteString("event_id", envelope.EventId);
            writer.WritePropertyName("payload");
            writer.WriteStartObject();
            if (envelope.Payload.Mode == CdcPayloadMode.Inline)
            {
                writer.WriteString("mode", "inline");
                writer.WriteString("blob", envelope.Payload.Blob ?? "");
            }
            else
            {
                writer.WriteString("mode", "ref");
                writer.WriteString("key", envelope.Payload.Key ?? "");
                writer.WriteString("sha256", envelope.Payload.Sha256 ?? "");
                writer.WriteNumber("uncompressed_len", envelope.Payload.UncompressedLen);
                writer.WriteNumber("compressed_len", envelope.Payload.CompressedLen);
                writer.WriteBoolean("chunked", envelope.Payload.Chunked);
                writer.WriteNumber("chunk_count", envelope.Payload.ChunkCount);
            }
            writer.WriteEndObject();
            writer.WriteEndObject();
        }
        return Encoding.UTF8.GetString(stream.ToArray());
    }

    public static ChangeRecord ParseRecord(string json)
    {
        try
        {
            using var doc = JsonDocument.Parse(json);
            return ParseRecordRoot(doc.RootElement);
        }
        catch (JsonException e)
        {
            throw new CdcFormatException($"invalid ChangeRecord JSON: {e.Message}", e);
        }
        catch (OverflowException e)
        {
            throw new CdcFormatException("ChangeRecord number is out of range", e);
        }
        catch (FormatException e)
        {
            throw new CdcFormatException($"invalid ChangeRecord number: {e.Message}", e);
        }
    }

    /// <summary>Parses canonical ChangeRecord JSON directly from UTF-8 bytes.</summary>
    public static ChangeRecord ParseRecord(ReadOnlyMemory<byte> utf8)
    {
        try
        {
            using var doc = JsonDocument.Parse(utf8);
            return ParseRecordRoot(doc.RootElement);
        }
        catch (JsonException e)
        {
            throw new CdcFormatException($"invalid ChangeRecord JSON: {e.Message}", e);
        }
        catch (OverflowException e)
        {
            throw new CdcFormatException("ChangeRecord number is out of range", e);
        }
        catch (FormatException e)
        {
            throw new CdcFormatException($"invalid ChangeRecord number: {e.Message}", e);
        }
    }

    private static ChangeRecord ParseRecordRoot(JsonElement root)
    {
        if (root.ValueKind != JsonValueKind.Object)
        {
            throw new CdcFormatException("record is not a JSON object");
        }
        var schema = new List<CdcColumnSchema>();
        if (root.TryGetProperty("schema", out var schemaElement) && schemaElement.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in schemaElement.EnumerateArray())
            {
                schema.Add(new CdcColumnSchema
                {
                    Name = RequiredString(item, "name"),
                    TypeName = RequiredString(item, "type_name"),
                    Nullable = OptionalBool(item, "nullable", true),
                    PrimaryKey = OptionalBool(item, "primary_key", false),
                    Ordinal = checked((uint)OptionalUInt64(item, "ordinal", 0)),
                });
            }
        }
        return new ChangeRecord
        {
            Source = RequiredString(root, "source"),
            Table = RequiredString(root, "table"),
            Op = CdcOps.Parse(RequiredString(root, "op")),
            Key = RequiredString(root, "key"),
            Position = ParsePosition(RequiredProperty(root, "position")),
            Schema = schema,
            Before = ParseValueArray(root, "before"),
            After = ParseValueArray(root, "after"),
            TsMs = OptionalUInt64(root, "ts_ms", 0),
        };
    }

    private static CdcPosition ParsePosition(JsonElement element)
    {
        if (element.ValueKind != JsonValueKind.Object)
        {
            throw new CdcFormatException("position is not an object");
        }
        var kind = RequiredString(element, "kind");
        return kind switch
        {
            "sql_server" => new CdcPosition
            {
                Kind = CdcPositionKind.SqlServer,
                Lsn = RequiredString(element, "lsn"),
                Seqval = RequiredString(element, "seqval"),
            },
            "mongo_db" => new CdcPosition
            {
                Kind = CdcPositionKind.MongoDb,
                ResumeToken = RequiredString(element, "resume_token"),
                OperationTimeMs = OptionalUInt64(element, "operation_time_ms", 0),
            },
            "postgres" => new CdcPosition
            {
                Kind = CdcPositionKind.Postgres,
                PostgresLsn = RequiredUInt64(element, "lsn"),
            },
            "maria_db" => new CdcPosition
            {
                Kind = CdcPositionKind.MariaDb,
                Gtid = RequiredString(element, "gtid"),
            },
            _ => throw new CdcFormatException($"unknown position kind '{kind}'"),
        };
    }

    private static IReadOnlyList<CdcValue>? ParseValueArray(JsonElement root, string name)
    {
        if (!root.TryGetProperty(name, out var array) || array.ValueKind == JsonValueKind.Null)
        {
            return null;
        }
        if (array.ValueKind != JsonValueKind.Array)
        {
            throw new CdcFormatException($"record {name} is not an array");
        }
        var values = new List<CdcValue>();
        foreach (var item in array.EnumerateArray())
        {
            values.Add(ParseValue(item));
        }
        return values;
    }

    private static CdcValue ParseValue(JsonElement element)
    {
        if (element.ValueKind == JsonValueKind.String)
        {
            return element.GetString() switch
            {
                "Null" => new CdcValue { Kind = CdcValueKind.Null },
                "ToastUnchanged" => new CdcValue { Kind = CdcValueKind.ToastUnchanged },
                var other => throw new CdcFormatException($"unknown unit Value variant '{other}'"),
            };
        }
        if (element.ValueKind != JsonValueKind.Object || !element.EnumerateObject().Any())
        {
            throw new CdcFormatException("Value is not a tagged object");
        }
        var property = element.EnumerateObject().First();
        if (property.Value.ValueKind != JsonValueKind.Object
            || !property.Value.TryGetProperty("0", out var inner))
        {
            throw new CdcFormatException($"Value variant '{property.Name}' has no payload");
        }
        return property.Name switch
        {
            "Bool" => new CdcValue
            {
                Kind = CdcValueKind.Bool,
                BoolValue = inner.ValueKind == JsonValueKind.True,
            },
            "Int" => new CdcValue { Kind = CdcValueKind.Int, Int64Value = inner.GetInt64() },
            "UInt" => new CdcValue { Kind = CdcValueKind.UInt, UInt64Value = inner.GetUInt64() },
            "Decimal" => new CdcValue { Kind = CdcValueKind.Decimal, TextValue = inner.GetString() },
            "Timestamp" => new CdcValue { Kind = CdcValueKind.Timestamp, TextValue = inner.GetString() },
            "Uuid" => new CdcValue { Kind = CdcValueKind.Uuid, TextValue = inner.GetString() },
            "ObjectId" => new CdcValue { Kind = CdcValueKind.ObjectId, TextValue = inner.GetString() },
            "Bytes" => new CdcValue { Kind = CdcValueKind.Bytes, TextValue = inner.GetString() },
            "Text" => new CdcValue { Kind = CdcValueKind.Text, TextValue = inner.GetString() },
            "Document" => new CdcValue { Kind = CdcValueKind.Document, TextValue = inner.GetString() },
            _ => throw new CdcFormatException($"unknown Value variant '{property.Name}'"),
        };
    }

    private static JsonElement RequiredProperty(JsonElement element, string name)
    {
        if (!element.TryGetProperty(name, out var value))
        {
            throw new CdcFormatException($"missing JSON property '{name}'");
        }
        return value;
    }

    private static string RequiredString(JsonElement element, string name)
    {
        var value = RequiredProperty(element, name);
        if (value.ValueKind != JsonValueKind.String)
        {
            throw new CdcFormatException($"JSON property '{name}' is not a string");
        }
        return value.GetString() ?? "";
    }

    private static int RequiredInt(JsonElement element, string name)
    {
        var value = RequiredProperty(element, name);
        if (value.ValueKind != JsonValueKind.Number || !value.TryGetInt32(out var result))
        {
            throw new CdcFormatException($"JSON property '{name}' is not a 32-bit number");
        }
        return result;
    }

    private static bool RequiredBool(JsonElement element, string name)
    {
        var value = RequiredProperty(element, name);
        if (value.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
        {
            throw new CdcFormatException($"JSON property '{name}' is not a boolean");
        }
        return value.GetBoolean();
    }

    private static bool OptionalBool(JsonElement element, string name, bool fallback)
    {
        if (!element.TryGetProperty(name, out var value))
        {
            return fallback;
        }
        if (value.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
        {
            throw new CdcFormatException($"JSON property '{name}' is not a boolean");
        }
        return value.GetBoolean();
    }

    private static ulong RequiredUInt64(JsonElement element, string name)
    {
        var value = RequiredProperty(element, name);
        if (value.ValueKind != JsonValueKind.Number || !value.TryGetUInt64(out var result))
        {
            throw new CdcFormatException($"JSON property '{name}' is not an unsigned 64-bit number");
        }
        return result;
    }

    private static ulong OptionalUInt64(JsonElement element, string name, ulong fallback)
    {
        if (!element.TryGetProperty(name, out var value))
        {
            return fallback;
        }
        if (value.ValueKind != JsonValueKind.Number || !value.TryGetUInt64(out var result))
        {
            throw new CdcFormatException($"JSON property '{name}' is not an unsigned 64-bit number");
        }
        return result;
    }
}

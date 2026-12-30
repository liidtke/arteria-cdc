using Arteria;

namespace Arteria.Cdc;

/// <summary>An envelope, blob header or record is malformed or unsupported.</summary>
public class CdcFormatException : Exception
{
    public CdcFormatException(string message, Exception? inner = null) : base(message, inner) { }
}

/// <summary>A referenced blob (root or chunk) is not present in KV.</summary>
public sealed class CdcBlobMissingException : Exception
{
    public string Key { get; }

    public CdcBlobMissingException(string key)
        : base($"CDC blob key '{key}' is missing from KV")
    {
        Key = key;
    }
}

/// <summary>The uncompressed payload or blob header SHA-256 did not match the expected digest.</summary>
public sealed class CdcHashMismatchException : Exception
{
    public string? Key { get; }

    public CdcHashMismatchException(string message, string? key = null, Exception? inner = null)
        : base(message, inner)
    {
        Key = key;
    }
}

/// <summary>A transient KV transport failure (connection timeout, failover, server LOADING/READONLY).</summary>
public sealed class CdcTransientException : Exception
{
    public CdcTransientException(string message, Exception? inner = null) : base(message, inner) { }
}

/// <summary>Throw from a CDC handler to dead-letter the delivery instead of retrying it.</summary>
public sealed class CdcDeadLetterException : DeadLetterException
{
    public CdcDeadLetterException(string reason) : base(reason) { }
}

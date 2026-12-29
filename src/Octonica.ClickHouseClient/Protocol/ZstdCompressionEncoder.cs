#region License Apache 2.0
/* Copyright 2026 Octonica
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#endregion

#if NET11_0_OR_GREATER

using System;
using System.Buffers;
using System.IO.Compression;
using Octonica.ClickHouseClient.Exceptions;

namespace Octonica.ClickHouseClient.Protocol;

internal sealed class ZstdCompressionEncoder : CompressionEncoderBase
{
    public static int MinCompressionLevel => ZstandardCompressionOptions.MinQuality;

    public static int MaxCompressionLevel => ZstandardCompressionOptions.MaxQuality;

    // The same as the default value of the server setting network_zstd_compression_level (#114)
    private const int CompressionLevel = 3;

    private readonly ZstandardEncoder _encoder;
    private readonly byte[] _rawBuffer;
    private readonly byte[] _compressedBuffer;

    private int _rawSize;
    private int _compressedSize;
    private int _compressedAvailable = -1;

    protected override byte AlgorithmIdentifier => CompressionMethodCodes.Zstd;

    public override ClickHouseCompressionAlgorithm Algorithm => ClickHouseCompressionAlgorithm.Zstd;

    public ZstdCompressionEncoder(int bufferSize, int blockSize)
        : this(bufferSize, blockSize, null)
    {
    }

    public ZstdCompressionEncoder(int bufferSize, int blockSize, int? compressionLevel)
        : base(bufferSize)
    {
        _rawBuffer = new byte[blockSize];
        _compressedBuffer = new byte[checked((int)ZstandardEncoder.GetMaxCompressedLength(blockSize))];
        _encoder = new ZstandardEncoder(compressionLevel ?? CompressionLevel);
    }

    protected override int ConsumeNext(byte[] source, int offset, int length)
    {
        _compressedAvailable = -1;

        var count = Math.Min(length, _rawBuffer.Length - _rawSize);
        Array.Copy(source, offset, _rawBuffer, _rawSize, count);
        _rawSize += count;
        return count;
    }

    protected override int EncodeNext(byte[] target, int offset, int length)
    {
        return Encode(target, offset, length);
    }

    protected override int EncodeFinal(byte[] target, int offset, int length)
    {
        return Encode(target, offset, length);
    }

    private int Encode(byte[] target, int offset, int length)
    {
        if (_compressedAvailable < 0)
        {
            // The server decompresses blocks independently, so each block must be a complete ZSTD frame
            _encoder.Reset();
            var status = _encoder.Compress(new ReadOnlySpan<byte>(_rawBuffer, 0, _rawSize), _compressedBuffer, out var bytesConsumed, out _compressedSize, isFinalBlock: true);
            if (status != OperationStatus.Done || bytesConsumed != _rawSize)
                throw new ClickHouseException(ClickHouseErrorCodes.InternalError, $"Internal error. ZSTD compression failed. Status: {status}. Consumed {bytesConsumed} of {_rawSize} bytes.");

            _rawSize = 0;
            _compressedAvailable = _compressedSize;
        }

        var maxLen = Math.Min(length, _compressedAvailable);
        Array.Copy(_compressedBuffer, _compressedSize - _compressedAvailable, target, offset, maxLen);
        _compressedAvailable -= maxLen;

        return maxLen;
    }

    public override void Dispose()
    {
        _encoder.Dispose();
    }
}

#endif

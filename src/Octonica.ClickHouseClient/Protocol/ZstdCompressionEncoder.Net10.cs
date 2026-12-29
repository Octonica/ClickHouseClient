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

#if NET8_0_OR_GREATER && !NET11_0_OR_GREATER

using System;
using Octonica.ClickHouseClient.Exceptions;
using ZstdSharp;

namespace Octonica.ClickHouseClient.Protocol;

internal sealed class ZstdCompressionEncoder : CompressionEncoderBase
{
    public static int MinCompressionLevel => Compressor.MinCompressionLevel;

    public static int MaxCompressionLevel => Compressor.MaxCompressionLevel;

    // The same as the default value of the server setting network_zstd_compression_level (#114)
    private const int CompressionLevel = 3;

    private readonly Compressor _compressor;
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
        _compressedBuffer = new byte[Compressor.GetCompressBound(blockSize)];
        _compressor = new Compressor(compressionLevel ?? CompressionLevel);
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
            if (!_compressor.TryWrap(new ReadOnlySpan<byte>(_rawBuffer, 0, _rawSize), _compressedBuffer, out _compressedSize))
                throw new ClickHouseException(ClickHouseErrorCodes.InternalError, $"Internal error. ZSTD compression failed. The destination buffer of {_compressedBuffer.Length} bytes is too small for {_rawSize} bytes of source data.");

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
        _compressor.Dispose();
    }
}

#endif

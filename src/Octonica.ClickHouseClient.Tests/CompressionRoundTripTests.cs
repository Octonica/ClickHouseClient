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

using System;
using System.Buffers;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Octonica.ClickHouseClient.Exceptions;
using Octonica.ClickHouseClient.Protocol;
using Xunit;
using DataKind = Octonica.ClickHouseClient.Tests.Lz4CompressionEncoderTests.DataKind;

namespace Octonica.ClickHouseClient.Tests;

/// <summary>
/// Compresses data with the client's encoder, splits the result into small parts and reads it with the client's reader.
/// </summary>
public class CompressionRoundTripTests
{
    // The size of the checksum (16 bytes) and the block header (9 bytes)
    private const int FullHeaderSize = 25;

    private const byte EndMarker = 0xA5;

    private static readonly ClickHouseCompressionAlgorithm[] SupportedAlgorithms =
    {
        ClickHouseCompressionAlgorithm.Lz4,
#if NET11_0_OR_GREATER
        ClickHouseCompressionAlgorithm.Zstd
#endif
    };

    public static TheoryData<ClickHouseCompressionAlgorithm, DataKind, int, int> SplitCases
    {
        get
        {
            var result = new TheoryData<ClickHouseCompressionAlgorithm, DataKind, int, int>();
            foreach (var algorithm in SupportedAlgorithms)
            {
                foreach (var kind in new[] { DataKind.Zeros, DataKind.Random, DataKind.Pattern })
                {
                    // Parts are split inside of the header, right after it and inside of compressed data
                    foreach (var partSize in new[] { 1, 7, FullHeaderSize - 1, FullHeaderSize, 4096 })
                    {
                        result.Add(algorithm, kind, 1000, partSize); // Single block
                        result.Add(algorithm, kind, 50_000, partSize); // Several blocks
                    }
                }
            }

            return result;
        }
    }

    public static TheoryData<ClickHouseCompressionAlgorithm, int> PartSizeCases
    {
        get
        {
            var result = new TheoryData<ClickHouseCompressionAlgorithm, int>();
            foreach (var algorithm in SupportedAlgorithms)
            {
                foreach (var partSize in new[] { 1, 7, FullHeaderSize - 1, FullHeaderSize, 4096 })
                    result.Add(algorithm, partSize);
            }

            return result;
        }
    }

    [Theory]
    [MemberData(nameof(SplitCases))]
    public async Task CompressSplitDecompress(ClickHouseCompressionAlgorithm algorithm, DataKind kind, int dataSize, int partSize)
    {
        var data = Lz4CompressionEncoderTests.CreateData(kind, dataSize);
        var compressed = CompressionTestHelper.Compress(algorithm, data, 8 * 1024);

        foreach (var async in new[] { false, true })
        {
            using var stream = new PartialReadStream(compressed.Append(EndMarker).ToArray(), partSize);
            using var reader = new ClickHouseBinaryProtocolReader(stream, 4096);

            Assert.Equal(data, await ReadCompressed(reader, dataSize, async));

            // The reader must stop exactly at the end of the compressed stream
            Assert.Equal(EndMarker, await reader.ReadByte(async, TestContext.Current.CancellationToken));
        }
    }

    [Theory]
    [MemberData(nameof(PartSizeCases))]
    public async Task ReadValuesCrossingBlockBoundaries(ClickHouseCompressionAlgorithm algorithm, int partSize)
    {
        const int valueCount = 1000;

        // The leading byte shifts values, so that each boundary between blocks splits a value
        var data = Enumerable.Range(0, valueCount).SelectMany(BitConverter.GetBytes).Prepend(EndMarker).ToArray();
        var compressed = CompressionTestHelper.Compress(algorithm, data, 1024);

        // The internal buffer is smaller than the header of the block
        using var stream = new PartialReadStream(compressed, partSize);
        using var reader = new ClickHouseBinaryProtocolReader(stream, 16);

        await reader.BeginDecompress(false, TestContext.Current.CancellationToken);
        Assert.Equal(EndMarker, await reader.ReadByte(false, TestContext.Current.CancellationToken));
        for (int i = 0; i < valueCount; i++)
            Assert.Equal(i, await reader.ReadInt32(false, TestContext.Current.CancellationToken));
        reader.EndDecompress();
    }

    [Fact]
    public async Task UnknownAlgorithm()
    {
        var compressed = CompressionTestHelper.Compress(ClickHouseCompressionAlgorithm.Lz4, new byte[100], 1024);
        compressed[16] = 0x97;

        using var reader = new ClickHouseBinaryProtocolReader(new PartialReadStream(compressed, 4096), 4096);
        var ex = await Assert.ThrowsAsync<ClickHouseException>(() => ReadCompressed(reader, 100, false));
        Assert.Equal(ClickHouseErrorCodes.CompressionDecoderError, ex.ErrorCode);
        Assert.Contains("0x97", ex.Message);
    }

#if NET11_0_OR_GREATER
    [Theory]
    [InlineData(ClickHouseCompressionAlgorithm.Lz4, ClickHouseCompressionAlgorithm.Zstd)]
    [InlineData(ClickHouseCompressionAlgorithm.Zstd, ClickHouseCompressionAlgorithm.Lz4)]
    public async Task AlgorithmChangeWithinStream(ClickHouseCompressionAlgorithm first, ClickHouseCompressionAlgorithm second)
    {
        var data = Lz4CompressionEncoderTests.CreateData(DataKind.Pattern, 1000);
        var compressed = CompressionTestHelper.Compress(first, data, 1024)
            .Concat(CompressionTestHelper.Compress(second, data, 1024))
            .ToArray();

        using var reader = new ClickHouseBinaryProtocolReader(new PartialReadStream(compressed, 4096), 4096);
        var ex = await Assert.ThrowsAsync<ClickHouseException>(() => ReadCompressed(reader, 2 * data.Length, false));
        Assert.Equal(ClickHouseErrorCodes.CompressionDecoderError, ex.ErrorCode);
    }

    [Fact]
    public async Task AlgorithmChangeBetweenStreams()
    {
        var algorithms = new[] { ClickHouseCompressionAlgorithm.Lz4, ClickHouseCompressionAlgorithm.Zstd, ClickHouseCompressionAlgorithm.Zstd, ClickHouseCompressionAlgorithm.Lz4 };
        var data = Lz4CompressionEncoderTests.CreateData(DataKind.Pattern, 5000);
        var compressed = algorithms.SelectMany(a => CompressionTestHelper.Compress(a, data, 1024)).ToArray();

        using var reader = new ClickHouseBinaryProtocolReader(new PartialReadStream(compressed, 100), 4096);
        foreach (var _ in algorithms)
            Assert.Equal(data, await ReadCompressed(reader, data.Length, false));
    }

    [Theory]
    [InlineData(FullHeaderSize)] // The magic number of the ZSTD frame
    [InlineData(-1)] // The end of the last ZSTD block
    public async Task CorruptedZstdBlock(int position)
    {
        var data = Lz4CompressionEncoderTests.CreateData(DataKind.Pattern, 1000);
        var compressed = CompressionTestHelper.Compress(ClickHouseCompressionAlgorithm.Zstd, data, 1024);
        compressed[position < 0 ? compressed.Length + position : position] ^= 0xFF;

        using var reader = new ClickHouseBinaryProtocolReader(new PartialReadStream(compressed, 4096), 4096);
        var ex = await Assert.ThrowsAsync<ClickHouseException>(() => ReadCompressed(reader, data.Length, false));
        Assert.Equal(ClickHouseErrorCodes.CompressionDecoderError, ex.ErrorCode);
    }

    [Theory]
    [InlineData(999)]
    [InlineData(1001)]
    public async Task WrongDecompressedSize(int decompressedSize)
    {
        var data = Lz4CompressionEncoderTests.CreateData(DataKind.Pattern, 1000);
        var compressed = CompressionTestHelper.Compress(ClickHouseCompressionAlgorithm.Zstd, data, 1024);
        Assert.True(BitConverter.TryWriteBytes(compressed.AsSpan(FullHeaderSize - sizeof(int)), decompressedSize));

        using var reader = new ClickHouseBinaryProtocolReader(new PartialReadStream(compressed, 4096), 4096);
        var ex = await Assert.ThrowsAsync<ClickHouseException>(() => ReadCompressed(reader, decompressedSize, false));
        Assert.Equal(ClickHouseErrorCodes.CompressionDecoderError, ex.ErrorCode);
    }
#else
    [Fact]
    public async Task ZstdIsNotSupported()
    {
        // The reader must report the problem as soon as it receives the method byte
        var header = new byte[FullHeaderSize];
        header[16] = 0x90;

        using var reader = new ClickHouseBinaryProtocolReader(new PartialReadStream(header, 4096), 4096);
        var ex = await Assert.ThrowsAsync<ClickHouseException>(() => ReadCompressed(reader, 1, false));
        Assert.Equal(ClickHouseErrorCodes.FeatureNotImplemented, ex.ErrorCode);
        Assert.Contains("network_compression_method=LZ4", ex.Message);
    }
#endif

    private static async Task<byte[]> ReadCompressed(ClickHouseBinaryProtocolReader reader, int size, bool async)
    {
        var result = new byte[size];
        var position = 0;

        await reader.BeginDecompress(async, TestContext.Current.CancellationToken);
        while (position < size)
        {
            var readSize = await reader.ReadRaw(
                sequence =>
                {
                    var part = sequence.Slice(0, Math.Min(sequence.Length, size - position));
                    part.CopyTo(result.AsSpan(position));
                    return new SequenceSize((int)part.Length, (int)part.Length);
                },
                async,
                TestContext.Current.CancellationToken);

            position += readSize.Bytes;
        }

        reader.EndDecompress();
        return result;
    }

    /// <summary>
    /// Emulates a network stream which returns at most the specified number of bytes at once.
    /// </summary>
    private sealed class PartialReadStream : MemoryStream
    {
        private readonly int _partSize;

        public PartialReadStream(byte[] data, int partSize)
            : base(data, false)
        {
            _partSize = partSize;
        }

        public override int Read(Span<byte> buffer)
        {
            // MemoryStream.Read(Span<byte>) of a derived class calls Read(byte[], int, int)
            return base.Read(buffer.Slice(0, Math.Min(buffer.Length, _partSize)));
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return new ValueTask<int>(Read(buffer.Span));
        }
    }
}

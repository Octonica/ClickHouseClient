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
using System.Collections.Generic;
using System.Runtime.InteropServices;
using K4os.Compression.LZ4;
using Octonica.ClickHouseClient.Protocol;
using Octonica.ClickHouseClient.Utils;
using Xunit;

namespace Octonica.ClickHouseClient.Tests;

internal static class CompressionTestHelper
{
    private const int CityHashSize = 16;
    private const int BlockHeaderSize = 1 + 2 * sizeof(int);

    public static void Write(CompressionEncoderBase encoder, ReadOnlySpan<byte> data, int sizeHint)
    {
        var span = encoder.GetSpan(sizeHint);
        data.CopyTo(span);
        encoder.Advance(data.Length);
    }

    public static byte[] Complete(CompressionEncoderBase encoder)
    {
        var output = new ReadWriteBuffer(4096);
        encoder.Complete(output);
        output.Flush();

        var sequence = output.Read();
        var result = sequence.ToArray();
        output.ConfirmRead(result.Length);
        return result;
    }

    public static CompressionEncoderBase CreateEncoder(ClickHouseCompressionAlgorithm algorithm, int bufferSize, int blockSize)
    {
        return algorithm switch
        {
            ClickHouseCompressionAlgorithm.Lz4 => new Lz4CompressionEncoder(bufferSize, blockSize),
            ClickHouseCompressionAlgorithm.Zstd => new ZstdCompressionEncoder(bufferSize, blockSize),
            _ => throw new ArgumentOutOfRangeException(nameof(algorithm), algorithm, null)
        };
    }

    public static byte[] Compress(ClickHouseCompressionAlgorithm algorithm, ReadOnlySpan<byte> data, int blockSize)
    {
        const int bufferSize = 4096;
        using var encoder = CreateEncoder(algorithm, bufferSize, blockSize);
        for (int position = 0; position < data.Length; position += bufferSize)
        {
            var length = Math.Min(bufferSize, data.Length - position);
            Write(encoder, data.Slice(position, length), length);
        }

        return Complete(encoder);
    }

    public static List<byte[]> ReadLz4Blocks(byte[] compressed)
    {
        return ReadBlocks(compressed, ClickHouseCompressionAlgorithm.Lz4);
    }

    /// <summary>
    /// Splits compressed data into blocks, verifies the method byte and the checksum of each block and decompresses it.
    /// The block layout is: CityHash128 checksum (16 bytes), the method byte (0x82 for LZ4, 0x90 for ZSTD),
    /// the size of the block without the checksum (4 bytes), the size of decompressed data (4 bytes), compressed data.
    /// </summary>
    public static List<byte[]> ReadBlocks(byte[] compressed, ClickHouseCompressionAlgorithm algorithm)
    {
        var methodByte = algorithm == ClickHouseCompressionAlgorithm.Zstd ? 0x90 : 0x82;
        var blocks = new List<byte[]>();
        var position = 0;
        while (position < compressed.Length)
        {
            Assert.Equal(methodByte, compressed[position + CityHashSize]);

            var compressedSize = BitConverter.ToInt32(compressed, position + CityHashSize + 1);
            var rawSize = BitConverter.ToInt32(compressed, position + CityHashSize + 1 + sizeof(int));

            var checksum = CityHash.CityHash128(new ReadOnlySequence<byte>(compressed, position + CityHashSize, compressedSize));
            var checksumBytes = MemoryMarshal.AsBytes(MemoryMarshal.CreateReadOnlySpan(ref checksum, 1));
            Assert.Equal(checksumBytes.ToArray(), compressed.AsSpan(position, CityHashSize).ToArray());

            var block = new byte[rawSize];
            var source = compressed.AsSpan(position + CityHashSize + BlockHeaderSize, compressedSize - BlockHeaderSize);
            Assert.Equal(rawSize, Decode(source, block, algorithm));
            blocks.Add(block);

            position += CityHashSize + compressedSize;
        }

        Assert.Equal(compressed.Length, position);
        return blocks;
    }

    private static int Decode(ReadOnlySpan<byte> source, Span<byte> target, ClickHouseCompressionAlgorithm algorithm)
    {
        switch (algorithm)
        {
            case ClickHouseCompressionAlgorithm.Lz4:
                return LZ4Codec.Decode(source, target);

            case ClickHouseCompressionAlgorithm.Zstd:
#if NET11_0_OR_GREATER
                Assert.True(System.IO.Compression.ZstandardDecoder.TryDecompress(source, target, out var bytesWritten));
                return bytesWritten;
#else
                using (var decompressor = new ZstdSharp.Decompressor())
                    return decompressor.Unwrap(source, target);
#endif

            default:
                throw new ArgumentOutOfRangeException(nameof(algorithm), algorithm, null);
        }
    }
}

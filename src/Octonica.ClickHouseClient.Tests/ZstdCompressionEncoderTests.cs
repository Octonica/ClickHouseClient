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

using System.Linq;
using Octonica.ClickHouseClient.Protocol;
using Xunit;
using DataKind = Octonica.ClickHouseClient.Tests.Lz4CompressionEncoderTests.DataKind;

namespace Octonica.ClickHouseClient.Tests;

public class ZstdCompressionEncoderTests
{
    [Theory]
    [InlineData(DataKind.Zeros, 8 * 1024, 1)]
    [InlineData(DataKind.Zeros, 8 * 1024, 100_000)]
    [InlineData(DataKind.Random, 8 * 1024, 1)]
    [InlineData(DataKind.Random, 8 * 1024, 100_000)]
    [InlineData(DataKind.Pattern, 8 * 1024, 100_000)]
    [InlineData(DataKind.Zeros, 1024 * 1024, 3 * 1024 * 1024 + 1)]
    [InlineData(DataKind.Random, 1024 * 1024, 3 * 1024 * 1024 + 1)]
    [InlineData(DataKind.Pattern, 1024 * 1024, 3 * 1024 * 1024 + 1)]
    public void RoundTrip(DataKind kind, int blockSize, int dataSize)
    {
        var data = Lz4CompressionEncoderTests.CreateData(kind, dataSize);

        var compressed = CompressionTestHelper.Compress(ClickHouseCompressionAlgorithm.Zstd, data, blockSize);
        var blocks = CompressionTestHelper.ReadBlocks(compressed, ClickHouseCompressionAlgorithm.Zstd);

        Assert.Equal((dataSize + blockSize - 1) / blockSize, blocks.Count);
        Assert.Equal(data, blocks.SelectMany(b => b));

        if (kind == DataKind.Zeros && dataSize > blockSize)
        {
            // Compressible data must actually be compressed
            Assert.True(compressed.Length < data.Length / 100, $"The size of compressed data is {compressed.Length} bytes, the size of source data is {data.Length} bytes.");
        }
    }

    [Fact]
    public void ReuseAfterReset()
    {
        using var encoder = new ZstdCompressionEncoder(4096, 1024);
        for (int message = 1; message <= 3; message++)
        {
            encoder.Reset();

            var data = Lz4CompressionEncoderTests.CreateData(DataKind.Random, message * 1000);
            CompressionTestHelper.Write(encoder, data, data.Length);

            var blocks = CompressionTestHelper.ReadBlocks(CompressionTestHelper.Complete(encoder), ClickHouseCompressionAlgorithm.Zstd);
            Assert.Equal(data, blocks.SelectMany(b => b));
        }
    }
}

#endif

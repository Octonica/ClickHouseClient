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
using System.IO.Compression;

namespace Octonica.ClickHouseClient.Protocol;

internal sealed class ZstdCompressionDecoder : CompressionDecoderBase
{
    protected override byte AlgorithmIdentifier => CompressionMethodCodes.Zstd;

    public override ClickHouseCompressionAlgorithm Algorithm => ClickHouseCompressionAlgorithm.Zstd;

    public ZstdCompressionDecoder(int bufferSize)
        : base(bufferSize)
    {
    }

    protected override int Decode(ReadOnlySpan<byte> source, Span<byte> target)
    {
        return ZstandardDecoder.TryDecompress(source, target, out var bytesWritten) ? bytesWritten : -1;
    }

    public override void Dispose()
    {
    }
}

#endif

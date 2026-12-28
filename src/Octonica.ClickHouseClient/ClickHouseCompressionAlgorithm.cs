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

namespace Octonica.ClickHouseClient;

/// <summary>
/// Specifies the algorithm which the client uses to compress data sent to the server.
/// </summary>
/// <remarks>
/// The server chooses the algorithm for its responses independently, based on the server setting <c>network_compression_method</c>.
/// The client detects the algorithm of a response automatically. Reading of ZSTD responses requires .NET 11 or later.
/// </remarks>
public enum ClickHouseCompressionAlgorithm
{
    /// <summary>
    /// Compression is disabled for both sent and received data.
    /// </summary>
    None = 0,

    /// <summary>
    /// Data is compressed with LZ4. This is the default.
    /// </summary>
    Lz4 = 1,

    /// <summary>
    /// Data is compressed with ZSTD. This algorithm requires .NET 11 or later.
    /// </summary>
    Zstd = 2
}

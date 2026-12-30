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

using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Octonica.ClickHouseClient.Protocol;
using Xunit;

namespace Octonica.ClickHouseClient.Tests
{
    public class HandshakeTests
    {
        [Fact]
        public async Task ReadServerHelloWithoutParallelReplicasVersion()
        {
            // ClickHouse 22.3 sends the timezone immediately after the revision (#111).
            using var stream = new MemoryStream();
            using var writer = new BinaryWriter(stream, Encoding.UTF8, leaveOpen: true);
            writer.Write("ClickHouse");
            Write7BitEncodedInt(writer, 22);
            Write7BitEncodedInt(writer, 3);
            Write7BitEncodedInt(writer, 54455);
            writer.Write("UTC");
            writer.Write("localhost");
            Write7BitEncodedInt(writer, 20);
            stream.Position = 0;

            using var reader = new ClickHouseBinaryProtocolReader(stream, 4096);
            var hello = await ServerHelloMessage.Read(reader, ClickHouseProtocolRevisions.CurrentRevision, false, CancellationToken.None);
            Assert.Equal("UTC", hello.ServerInfo.Timezone);
            Assert.Equal(0UL, hello.ServerInfo.ParallelReplicasProtocolVersion);
        }

        [Fact]
        public async Task WriteAddendumWithoutParallelReplicasVersion()
        {
            // ClickHouse 23.8 expects only the quota key in the addendum (#111).
            var addendum = new ClientHelloMessageAddendum.Builder { ProtocolRevision = 54465, QuotaKey = "q" }.Build();
            using var stream = new MemoryStream();
            using var writer = new ClickHouseBinaryProtocolWriter(stream, 4096);
            addendum.Write(writer);
            await writer.Flush(false, CancellationToken.None);

            Assert.Equal(new byte[] { 1, (byte)'q' }, stream.ToArray());
        }

        // BinaryWriter.Write7BitEncodedInt is protected on netcoreapp3.1.
        private static void Write7BitEncodedInt(BinaryWriter writer, int value)
        {
            uint v = (uint)value;
            while (v >= 0x80)
            {
                writer.Write((byte)(v | 0x80));
                v >>= 7;
            }

            writer.Write((byte)v);
        }
    }
}

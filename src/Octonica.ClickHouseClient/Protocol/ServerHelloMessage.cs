#region License Apache 2.0
/* Copyright 2019-2020, 2023, 2026 Octonica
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
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Octonica.ClickHouseClient.Exceptions;

namespace Octonica.ClickHouseClient.Protocol
{
    internal sealed class ServerHelloMessage : IServerMessage
    {
        public ServerMessageCode MessageCode => ServerMessageCode.Hello;

        public ClickHouseServerInfo ServerInfo { get; }

        public ChunkedPacketsMode SendChunkedMode { get; }

        public ChunkedPacketsMode ReceiveChunkedMode { get; }

        private ServerHelloMessage(ClickHouseServerInfo serverInfo, ChunkedPacketsMode sendChunkedMode, ChunkedPacketsMode receiveChunkedMode)
        {
            ServerInfo = serverInfo ?? throw new ArgumentNullException(nameof(serverInfo));
            SendChunkedMode = sendChunkedMode;
            ReceiveChunkedMode = receiveChunkedMode;
        }

        public static async Task<ServerHelloMessage> Read(ClickHouseBinaryProtocolReader reader, int protocolRevision, bool async, CancellationToken cancellationToken)
        {
            var serverName = await reader.ReadString(async, cancellationToken);
            var mj = await reader.Read7BitInt32(async, cancellationToken);
            var mr = await reader.Read7BitInt32(async, cancellationToken);
            var rv = await reader.Read7BitInt32(async, cancellationToken);
            if (rv < ClickHouseProtocolRevisions.MinSupportedRevision)
            {
                throw new ClickHouseException(
                    ClickHouseErrorCodes.ProtocolRevisionNotSupported,
                    $"The revision {rv} of ClickHouse server is not supported. Minimal supported revision is {ClickHouseProtocolRevisions.MinSupportedRevision}.");
            }

            var negotiatedRevision = Math.Min(rv, protocolRevision);
            ulong parralelReplicasProtocolVersion = 0;
            if (negotiatedRevision >= ClickHouseProtocolRevisions.MinRevisionWithVersionedParallelReplicasProtocol)
                parralelReplicasProtocolVersion = await reader.Read7BitUInt64(async, cancellationToken);

            var tz = await reader.ReadString(async, cancellationToken);
            var displayName = await reader.ReadString(async, cancellationToken);
            var versionPatch = await reader.Read7BitInt32(async, cancellationToken);
            var serverVersion = new ClickHouseVersion(mj, mr, versionPatch);

            var sendChunked = ChunkedPacketsMode.Unknown;
            var receiveChunked = ChunkedPacketsMode.Unknown;
            if(negotiatedRevision>= ClickHouseProtocolRevisions.MinRevisionWithChunkedPackets)
            {
                var sendChunkedStr = await reader.ReadString(async, cancellationToken);
                sendChunked = ParseChunkedMode(sendChunkedStr);

                var receiveChunkedStr = await reader.ReadString(async, cancellationToken);
                receiveChunked = ParseChunkedMode(receiveChunkedStr);
            }

            List<ClickHousePasswordComplexityRule>? complexityRules = null;
            if (negotiatedRevision >= ClickHouseProtocolRevisions.MinRevisionWithPasswordComplexityRules)
            {
                var rulesCount = await reader.Read7BitInt32(async, cancellationToken);
                if (rulesCount > 0)
                {
                    complexityRules = new List<ClickHousePasswordComplexityRule>(rulesCount);
                    for (int i = 0; i < rulesCount; i++)
                    {
                        var pattern = await reader.ReadString(async, cancellationToken);
                        var message = await reader.ReadString(async, cancellationToken);
                        var rule = new ClickHousePasswordComplexityRule(pattern, message);
                        complexityRules.Add(rule);
                    }
                }
            }

            if (negotiatedRevision >= ClickHouseProtocolRevisions.MinRevisionWithInterserverSecretV2)
                await reader.SkipBytes(8, async, cancellationToken); // nonce

            List<ClickHouseServerSetting>? settings = null;
            if (negotiatedRevision >= ClickHouseProtocolRevisions.MinRevisionWithServerSettings)
            {
                var name = await reader.ReadString(async, cancellationToken);

                // Empty string is a marker of the end of settings.
                if (!string.IsNullOrEmpty(name))
                {
                    settings ??= new List<ClickHouseServerSetting>();
                    do
                    {
                        var flags = await reader.Read7BitInt32(async, cancellationToken);
                        var value = await reader.ReadString(async, cancellationToken);
                        settings.Add(new ClickHouseServerSetting(name, value, (ClickHouseServerSettingFlags)flags));

                        // The name of the next setting or a marker of the end of settings
                        name = await reader.ReadString(async, cancellationToken);
                    } while (!string.IsNullOrEmpty(name));
                }
            }

            ulong queryPlanSerializationVersion = 0;
            if (negotiatedRevision >= ClickHouseProtocolRevisions.MinRevisionWithQeuryPlanSerialization)
                queryPlanSerializationVersion = await reader.Read7BitUInt64(async, cancellationToken);

            ulong clusterProcessingProtocolVersion = 0;
            if (negotiatedRevision >= ClickHouseProtocolRevisions.MinRevisionWithVersionedClusterFunctionProtocol)
                clusterProcessingProtocolVersion = await reader.Read7BitUInt64(async, cancellationToken);

            var serverInfo = new ClickHouseServerInfo(
                name: serverName,
                version: serverVersion,
                serverRevision: rv,
                revision: negotiatedRevision,
                timezone: tz,
                displayName: displayName,
                passwordComplexityRules: complexityRules?.AsReadOnly(),
                parallelReplicasProtocolVersion: parralelReplicasProtocolVersion,
                settings: settings?.AsReadOnly(),
                queryPlanSerializationVersion: queryPlanSerializationVersion,
                clusterProcessingProtocolVersion: clusterProcessingProtocolVersion);

            return new ServerHelloMessage(serverInfo, sendChunked, receiveChunked);
        }

        private static ChunkedPacketsMode ParseChunkedMode(string modeStr)
        {
            return modeStr switch
            {
                "notchunked" => ChunkedPacketsMode.NotChunked,
                "notchunked_optional" => ChunkedPacketsMode.NotChunkedOptional,
                "chunked" => ChunkedPacketsMode.Chunked,
                "chunked_optional" => ChunkedPacketsMode.ChunkedOptional,
                _ => throw new ClickHouseException(ClickHouseErrorCodes.ProtocolUnexpectedResponse, $"Unexpected chunked packets mode: '{modeStr}'."),
            };
        }
    }
}

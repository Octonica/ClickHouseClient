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

using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Octonica.ClickHouseClient.Exceptions;
using Xunit;

namespace Octonica.ClickHouseClient.Tests;

public class CompressionTests : ClickHouseTestsBase
{
    // Several compressed blocks per a data block
    private const int RowCount = 300_000;

    [Theory]
    [InlineData(ClickHouseCompressionAlgorithm.None, "LZ4")]
    [InlineData(ClickHouseCompressionAlgorithm.None, "ZSTD")]
    [InlineData(ClickHouseCompressionAlgorithm.Lz4, "LZ4")]
#if NET11_0_OR_GREATER
    [InlineData(ClickHouseCompressionAlgorithm.Lz4, "ZSTD")]
    [InlineData(ClickHouseCompressionAlgorithm.Zstd, "LZ4")]
    [InlineData(ClickHouseCompressionAlgorithm.Zstd, "ZSTD")]
#endif
    public async Task ReadResponse(ClickHouseCompressionAlgorithm clientAlgorithm, string serverMethod)
    {
        await using var connection = await OpenConnectionAsync(GetSettings(clientAlgorithm), TestContext.Current.CancellationToken);
        await CheckResponse(connection, serverMethod);
    }

#if NET11_0_OR_GREATER
    [Fact]
    public async Task ServerMethodChangesBetweenQueries()
    {
        await using var connection = await OpenConnectionAsync(GetSettings(ClickHouseCompressionAlgorithm.Lz4), TestContext.Current.CancellationToken);
        foreach (var serverMethod in new[] { "LZ4", "ZSTD", "LZ4" })
            await CheckResponse(connection, serverMethod);
    }
#else
    [Fact]
    public async Task ZstdResponseIsNotSupported()
    {
        await using var connection = await OpenConnectionAsync(GetSettings(ClickHouseCompressionAlgorithm.Lz4), TestContext.Current.CancellationToken);

        var ex = await Assert.ThrowsAnyAsync<ClickHouseException>(() => CheckResponse(connection, "ZSTD"));
        Assert.Equal(ClickHouseErrorCodes.FeatureNotImplemented, ex.ErrorCode);
    }
#endif

    [Theory]
    [InlineData(ClickHouseCompressionAlgorithm.None)]
    [InlineData(ClickHouseCompressionAlgorithm.Lz4)]
#if NET11_0_OR_GREATER
    [InlineData(ClickHouseCompressionAlgorithm.Zstd)]
#endif
    public async Task BulkInsert(ClickHouseCompressionAlgorithm clientAlgorithm)
    {
        var ct = TestContext.Current.CancellationToken;
        var tableName = GetTempTableName($"compression_{clientAlgorithm}");

        await using var connection = await OpenConnectionAsync(GetSettings(clientAlgorithm), ct);
        try
        {
            // The method of responses is set explicitly, because ZSTD is the default method of new servers
            await ExecuteNonQuery(connection, $"DROP TABLE IF EXISTS {tableName}");
            await ExecuteNonQuery(connection, $"CREATE TABLE {tableName}(id Int32, str String) ENGINE=Memory");

            var ids = Enumerable.Range(0, RowCount).ToList();
            var strings = ids.Select(GetString).ToList();

            await using (var writer = await connection.CreateColumnWriterAsync($"INSERT INTO {tableName}(id, str) SETTINGS network_compression_method='LZ4' VALUES", ct))
            {
                await writer.WriteTableAsync(new object[] { ids, strings }, RowCount, ct);
                await writer.EndWriteAsync(ct);
            }

            var command = connection.CreateCommand($"SELECT id, str FROM {tableName} ORDER BY id");
            await CheckRows(command, "LZ4");
        }
        finally
        {
            await ExecuteNonQuery(connection, $"DROP TABLE IF EXISTS {tableName}");
        }
    }

    // GetDefaultConnectionSettings caches the settings, so it can't be used with different algorithms
    private static ClickHouseConnectionSettings GetSettings(ClickHouseCompressionAlgorithm algorithm)
    {
        return ConnectionSettingsHelper.GetConnectionSettings(builder => builder.CompressionAlgorithm = algorithm);
    }

    private static string GetString(int id)
    {
        return $"Value #{id}";
    }

    private static async Task ExecuteNonQuery(ClickHouseConnection connection, string query)
    {
        var command = connection.CreateCommand(query);
        command.Settings.Add("network_compression_method", "LZ4");
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static Task CheckResponse(ClickHouseConnection connection, string serverMethod)
    {
        var command = connection.CreateCommand($"SELECT toInt32(number) AS id, concat('Value #', toString(number)) AS str FROM numbers({RowCount}) ORDER BY id");
        return CheckRows(command, serverMethod);
    }

    private static async Task CheckRows(ClickHouseCommand command, string serverMethod)
    {
        var ct = TestContext.Current.CancellationToken;
        command.Settings.Add("network_compression_method", serverMethod);

        var ids = new List<int>(RowCount);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var id = reader.GetInt32(0);
            Assert.Equal(GetString(id), reader.GetString(1));
            ids.Add(id);
        }

        Assert.Equal(Enumerable.Range(0, RowCount), ids);
    }
}

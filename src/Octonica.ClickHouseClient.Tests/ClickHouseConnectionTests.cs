#region License Apache 2.0
/* Copyright 2019-2021, 2023, 2026 Octonica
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
using System.Data;
using System.Linq;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Octonica.ClickHouseClient.Exceptions;
using Octonica.ClickHouseClient.Protocol;
using Octonica.ClickHouseClient.Types;
using Xunit;

namespace Octonica.ClickHouseClient.Tests
{
    public class ClickHouseConnectionTests : ClickHouseTestsBase
    {
        [Fact]
        public async Task Probe()
        {
            // This test checks the version of the ClickHouse server specified in the connection string.
            // Its only purpose is to check if the CI pipeline has passed suitable connection settings.
            await using var cn = await OpenConnectionAsync();
            Assert.NotNull(cn.ServerInfo);
            Assert.InRange(cn.ServerInfo.ServerRevision, ClickHouseProtocolRevisions.CurrentRevision, int.MaxValue);
        }

        [Fact]
        public void ShouldUnwrapConnectionOpenExceptions()
        {
            var sb = new ClickHouseConnectionStringBuilder { Host = "none.example.com" };
            using var conn = new ClickHouseConnection(sb);
            var exception = Assert.ThrowsAny<SocketException>(() => conn.Open());
            Assert.Equal(SocketError.HostNotFound, exception.SocketErrorCode);
        }

        [Fact]
        public async Task CanConnectWithUserAndPassword()
        {
            var settings = GetDefaultConnectionSettings();
            settings = new ClickHouseConnectionStringBuilder(settings) { Database = null }.BuildSettings();

            Assert.False(string.IsNullOrEmpty(settings.User));
            Assert.Null(settings.Database);

            await using var conn = new ClickHouseConnection(settings);
            await conn.OpenAsync();
            Assert.Equal(string.Empty, conn.Database);

            var currentUser = await conn.CreateCommand("select currentUser()").ExecuteScalarAsync<string>();
            var currentDb = await conn.CreateCommand("select currentDatabase()").ExecuteScalarAsync<string>();

            Assert.Equal(settings.User, currentUser);
            Assert.False(string.IsNullOrEmpty(currentDb));
        }

        [Fact]
        public async Task TryPing()
        {
            await using var cn = new ClickHouseConnection(GetDefaultConnectionSettings());

            var ex = await Assert.ThrowsAnyAsync<ClickHouseException>(() => cn.TryPingAsync());
            Assert.Equal(ClickHouseErrorCodes.ConnectionClosed, ex.ErrorCode);

            await cn.OpenAsync();
            Assert.True(await cn.TryPingAsync());

            var cmd = cn.CreateCommand("SELECT * FROM system.one");
            Assert.True(await cn.TryPingAsync());
            await using (var reader = await cmd.ExecuteReaderAsync())
            {
                Assert.False(await cn.TryPingAsync());
                Assert.True(await reader.ReadAsync());
                Assert.False(await cn.TryPingAsync());
                Assert.False(await reader.ReadAsync());
                Assert.True(await cn.TryPingAsync());
            }

            await using (await cmd.ExecuteReaderAsync())
            {
                Assert.False(await cn.TryPingAsync());
            }

            Assert.True(await cn.TryPingAsync());

            await WithTemporaryTable(
                "ping",
                "id Int32",
                async (_, tableName) =>
                {
                    await using (var writer = await cn.CreateColumnWriterAsync($"INSERT INTO {tableName} VALUES", CancellationToken.None))
                    {
                        Assert.False(await cn.TryPingAsync());
                        await writer.EndWriteAsync(CancellationToken.None);
                        Assert.True(await cn.TryPingAsync());
                    }

                    Assert.True(await cn.TryPingAsync());
                    await using (await cn.CreateColumnWriterAsync($"INSERT INTO {tableName} VALUES", CancellationToken.None))
                    {
                        Assert.False(await cn.TryPingAsync());
                    }

                    Assert.True(await cn.TryPingAsync());
                });
        }

        [Fact]
        public async Task OpenConnectionInParallel()
        {
            // Only one thread should open the connection and other threads should fail

            int counter = 0;
            var settings = GetDefaultConnectionSettings();
            await using var connection = new ClickHouseConnection(settings);
            connection.StateChange += OnStateChanged;

            var tcs = new TaskCompletionSource<bool>();

            var tasks = Enumerable.Range(0, 32).Select(_ => Task.Run(Open)).ToList();

            tcs.SetResult(true);
            await Assert.ThrowsAnyAsync<Exception>(() => Task.WhenAll(tasks));

            int notFailedTaskCount = 0;
            foreach (var task in tasks)
            {
                if (task.Exception == null)
                {
                    ++notFailedTaskCount;
                    continue;
                }

                var aggrEx = Assert.IsAssignableFrom<AggregateException>(task.Exception);
                Assert.Single(aggrEx.InnerExceptions);
                var ex = Assert.IsAssignableFrom<ClickHouseException>(aggrEx.InnerExceptions[0]);
                Assert.Equal(ClickHouseErrorCodes.InvalidConnectionState, ex.ErrorCode);
            }

            // There should be at least one completed task and several failed tasks
            Assert.True(notFailedTaskCount > 0 && notFailedTaskCount < tasks.Count);
            Assert.Equal(ConnectionState.Open, connection.State);
            Assert.Equal(0x10001, counter);

            void OnStateChanged(object sender, StateChangeEventArgs e)
            {
                Assert.Same(sender, connection);

                if (e.OriginalState == ConnectionState.Closed && e.CurrentState == ConnectionState.Connecting)
                    Interlocked.Increment(ref counter);

                if (e.OriginalState == ConnectionState.Connecting && e.CurrentState == ConnectionState.Open)
                    Interlocked.Add(ref counter, 0x10000);
            }

            async Task Open()
            {
                await tcs.Task;
                await connection.OpenAsync();
            }
        }

        [Theory]
        [InlineData(ConnectionState.Connecting, ConnectionState.Closed)]
        [InlineData(ConnectionState.Open, ConnectionState.Open)]
        [InlineData(ConnectionState.Closed, ConnectionState.Closed)]
        public async Task HandleCallbackException(ConnectionState throwOnState, ConnectionState expectedState)
        {
            var settings = GetDefaultConnectionSettings();
            await using var connection = new ClickHouseConnection(settings);
            connection.StateChange += OnStateChanged;

            var ex = await Assert.ThrowsAnyAsync<ClickHouseException>(async () =>
            {
                await connection.OpenAsync();
                await connection.CloseAsync();
            });

            Assert.Equal(expectedState, connection.State);
            Assert.Equal(ClickHouseErrorCodes.CallbackError, ex.ErrorCode);
            Assert.NotNull(ex.InnerException);
            Assert.Equal("You shall not pass!", ex.InnerException!.Message);

            void OnStateChanged(object sender, StateChangeEventArgs e)
            {
                Assert.Same(sender, connection);

                if (e.CurrentState == throwOnState)
                    throw new Exception("You shall not pass!");
            }
        }

        [Fact]
        public async Task HandleDoubleCallbackException()
        {
            var settings = GetDefaultConnectionSettings();
            await using var connection = new ClickHouseConnection(settings);
            connection.StateChange += OnStateChanged;

            var ex = await Assert.ThrowsAnyAsync<AggregateException>(() => connection.OpenAsync());

            Assert.Equal(ConnectionState.Closed, connection.State);
            Assert.Equal(2, ex.InnerExceptions.Count);
            Assert.Equal("You shall not pass!", ex.InnerExceptions[0].Message);
            Assert.Equal("How dare you!", ex.InnerExceptions[1].Message);

            void OnStateChanged(object sender, StateChangeEventArgs e)
            {
                Assert.Same(sender, connection);

                if (e.CurrentState == ConnectionState.Closed)
                    throw new Exception("How dare you!");

                if (e.CurrentState == ConnectionState.Connecting)
                    throw new Exception("You shall not pass!");
            }
        }

        [Fact]
        public async Task DisposeCallback()
        {
            bool disposed = false;
            await using(var connection=await OpenConnectionAsync())
            {
                connection.Disposed += OnDisposed;
            }

            Assert.True(disposed);

            void OnDisposed(object? sender, EventArgs eventArgs)
            {
                disposed = true;
            }
        }

        [Fact]
        public async Task KeepStateAfterServerError()
        {
            await using var cn = await OpenConnectionAsync();
            using var cmd = cn.CreateCommand();

            const string getSettingValueQuery = "SELECT value FROM system.settings WHERE name = 'max_block_size'";
            cmd.CommandText = getSettingValueQuery;
            var defaultValue = await cmd.ExecuteScalarAsync<string>();
            Assert.NotEqual("1234", defaultValue);

            // Change the state of the session
            cmd.CommandText = "SET max_block_size = 1234";
            await cmd.ExecuteNonQueryAsync();

            cmd.CommandText = "DROP TABLE unknown_table";
            await Assert.ThrowsAsync<ClickHouseServerException>(() => cmd.ExecuteNonQueryAsync());

            // The connection must be alive AND its state intact
            Assert.Equal(ConnectionState.Open, cn.State);
            cmd.CommandText = getSettingValueQuery;
            Assert.Equal("1234", await cmd.ExecuteScalarAsync<string>());
        }

        [Fact]
        public async Task KeepStateAfterServerErrorInDataReader()
        {
            await using var cn = await OpenConnectionAsync();
            using var cmd = cn.CreateCommand();

            const string getSettingValueQuery = "SELECT value FROM system.settings WHERE name = 'max_block_size'";
            cmd.CommandText = getSettingValueQuery;
            Assert.NotEqual("1234", await cmd.ExecuteScalarAsync<string>());

            // Change the state of the session
            cmd.CommandText = "SET max_block_size = 1234";
            await cmd.ExecuteNonQueryAsync();

            // Use one stream of single-row blocks so the server sends data before dividing by zero on row 11 (#127).
            cmd.CommandText = @"SELECT intDiv(1, toInt64(number) - 10) FROM numbers(11)
SETTINGS max_threads = 1, max_block_size = 1";

            int count = 0;
            await Assert.ThrowsAsync<ClickHouseServerException>(
                async () =>
                {
                    await using var reader = await cmd.ExecuteReaderAsync();
                    while (await reader.ReadAsync())
                        ++count;
                });

            Assert.True(count > 0, "The error must arrive after the first block was read.");

            // The connection must be alive AND its state intact
            Assert.Equal(ConnectionState.Open, cn.State);
            cmd.CommandText = getSettingValueQuery;
            Assert.Equal("1234", await cmd.ExecuteScalarAsync<string>());
        }

        [Fact]
        public async Task ReopenAfterClientSideFailure()
        {
            var ct = TestContext.Current.CancellationToken;

            var settings = GetDefaultConnectionSettings();
            // Profile events sent with every result, so the rejected type should be something not present in profile events tables
            var rejectingTypeInfoProvider = new TestRejectingTypeInfoProvider("Date");

            await using var cn = new ClickHouseConnection(settings, rejectingTypeInfoProvider);
            await cn.OpenAsync(ct);

            using var cmd = cn.CreateCommand("SELECT 1");
            Assert.Equal((byte)1, await cmd.ExecuteScalarAsync<byte>(ct));
            Assert.Equal(ConnectionState.Open, cn.State);

            cmd.CommandText = "SELECT toDate('2020-01-01')";
            var typeEx = await Assert.ThrowsAsync<ClickHouseException>(() => cmd.ExecuteScalarAsync(ct));
            Assert.Equal(ClickHouseErrorCodes.TypeNotSupported, typeEx.ErrorCode);
            Assert.Equal(ConnectionState.Broken, cn.State);

            cmd.CommandText = "SELECT 1";
            var closedEx = await Assert.ThrowsAsync<ClickHouseException>(() => cmd.ExecuteScalarAsync(ct));
            Assert.Equal(ClickHouseErrorCodes.ConnectionClosed, closedEx.ErrorCode);

            await cn.OpenAsync(ct);
            Assert.Equal(ConnectionState.Open, cn.State);
            cmd.CommandText = "SELECT 1";
            Assert.Equal((byte)1, await cmd.ExecuteScalarAsync<byte>(ct));
        }
    }
}

#region License Apache 2.0
/* Copyright 2019-2024, 2026 Octonica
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

using Octonica.ClickHouseClient.Exceptions;
using System;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Octonica.ClickHouseClient.Tests
{
    public class ClickHouseCommandTests : ClickHouseTestsBase
    {
        [Fact]
        public async Task SimpleExecuteScalar()
        {
            await using var cn = await OpenConnectionAsync();

            await using var cmd = cn.CreateCommand();
            cmd.CommandText = "select 42";
            var value = await cmd.ExecuteScalarAsync(CancellationToken.None);
            Assert.Equal((byte)42, value);
        }

        [Fact]
        public async Task ExecuteNonQuery()
        {
            await using var cn = await OpenConnectionAsync();

            await using var cmd = cn.CreateCommand();
            cmd.CommandText = "select 42 as answer union all select 43 as not_an_answer";

            var rowCount = await cmd.ExecuteNonQueryAsync(CancellationToken.None);
            Assert.Equal(2, rowCount);

            cmd.CommandText = "select 44";
            var value = cmd.ExecuteScalar();

            var byteValue = Assert.IsType<byte>(value);
            Assert.Equal<byte>(44, byteValue);
        }

        [Theory]
        [MemberData(nameof(ParameterModes))]
        public async Task Params(ClickHouseParameterMode parameterMode)
        {
            await using var cn = await OpenConnectionAsync(parameterMode);
            await using var cmd = cn.CreateCommand();

            cmd.CommandText =
                "select {a:UUID} a, {b} b, {long_parameter_name} /*+{_}*/ c, {d} d, {e123_456_789e} e, {_} f, {g} g, '{e123_456_789e}' h, '/v\\\\'`/v\\\\`, \"{a}\" i--{g} should not be replaced" +
                Environment.NewLine +
                "from (select 'some real value' as `{a}`)";

            var now = DateTime.Now;
            now = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, now.Second, DateTimeKind.Local);
            var id = Guid.NewGuid();

            cmd.Parameters.Add(new ClickHouseParameter("{a}") { DbType = DbType.String, Value = id.ToString("D") });
            cmd.Parameters.Add(new ClickHouseParameter("{B}") { DbType = DbType.Guid, Value = DBNull.Value });
            cmd.Parameters.Add(new ClickHouseParameter("LONG_parameter_NAME") { DbType = DbType.Int32 });
            cmd.Parameters.Add(new ClickHouseParameter("D") { Value = 42m });
            cmd.Parameters.Add(new ClickHouseParameter("{e123_456_789E}") { Value = "e123_456_789e" });
            cmd.Parameters.Add(new ClickHouseParameter("_"));
            cmd.Parameters.Add(new ClickHouseParameter("g") { Value = now });

            await using var reader = cmd.ExecuteReader();
            Assert.True(await reader.ReadAsync());

            Assert.Equal(id, reader.GetGuid(reader.GetOrdinal("a")));
            Assert.True(reader.IsDBNull(reader.GetOrdinal("b")));
            Assert.True(reader.IsDBNull(reader.GetOrdinal("c")));
            Assert.Equal(42m, reader.GetDecimal(reader.GetOrdinal("d")));
            Assert.Equal("e123_456_789e", reader.GetString(reader.GetOrdinal("e")));
            Assert.True(reader.IsDBNull(reader.GetOrdinal("f")));
            Assert.Equal(now, reader.GetDateTime(reader.GetOrdinal("g")));
            Assert.Equal("{e123_456_789e}", reader.GetString(reader.GetOrdinal("h")));
            Assert.Equal("some real value", reader.GetString(reader.GetOrdinal("i")));
            Assert.Equal(@"/v\", reader.GetString(reader.GetOrdinal(@"/v\")));

            Assert.False(await reader.ReadAsync());
        }

        [Theory]
        [MemberData(nameof(ParameterModes))]
        public async Task MsSqlLikeParams(ClickHouseParameterMode parameterMode)
        {
            await using var cn = await OpenConnectionAsync(parameterMode);
            await using var cmd = cn.CreateCommand();

            cmd.CommandText =
                "select cast(@a as UUID) a, @b b, @long_parameter_name /*+@_*/ c, @d d, {e123_456_789e} e, @_ f, {g} g, '@e123_456_789e' h, '/v\\\\\'`/v\\\\`, \"@a\" i--@g should not be replaced" +
                Environment.NewLine +
                "from (select 'some real value' as `@a`)";

            var now = DateTime.Now;
            now = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, now.Second, DateTimeKind.Local);
            var id = Guid.NewGuid();

            cmd.Parameters.Add(new ClickHouseParameter("{a}") { DbType = DbType.String, Value = id.ToString("D") });
            cmd.Parameters.Add(new ClickHouseParameter("@B") { DbType = DbType.Guid, Value = DBNull.Value });
            cmd.Parameters.Add(new ClickHouseParameter("@LONG_parameter_NAME") { DbType = DbType.Int32 });
            cmd.Parameters.Add(new ClickHouseParameter("@D") { Value = 42m });
            cmd.Parameters.Add(new ClickHouseParameter("e123_456_789E") { Value = "e123_456_789e" });
            cmd.Parameters.Add(new ClickHouseParameter("@_"));
            cmd.Parameters.Add(new ClickHouseParameter("g") { Value = now });

            await using var reader = cmd.ExecuteReader();
            Assert.True(await reader.ReadAsync());

            Assert.Equal(id, reader.GetGuid(reader.GetOrdinal("a")));
            Assert.True(reader.IsDBNull(reader.GetOrdinal("b")));
            Assert.True(reader.IsDBNull(reader.GetOrdinal("c")));
            Assert.Equal(42m, reader.GetDecimal(reader.GetOrdinal("d")));
            Assert.Equal("e123_456_789e", reader.GetString(reader.GetOrdinal("e")));
            Assert.True(reader.IsDBNull(reader.GetOrdinal("f")));
            Assert.Equal(now, reader.GetDateTime(reader.GetOrdinal("g")));
            Assert.Equal("@e123_456_789e", reader.GetString(reader.GetOrdinal("h")));
            Assert.Equal("some real value", reader.GetString(reader.GetOrdinal("i")));
            Assert.Equal(@"/v\", reader.GetString(reader.GetOrdinal(@"/v\")));

            Assert.False(await reader.ReadAsync());
        }

        [Theory]
        [MemberData(nameof(ParameterModes))]
        public async Task EmptyStringParam(ClickHouseParameterMode parameterMode)
        {
            const string query = @"select {url}, {data}";

            await using var cn = await OpenConnectionAsync(parameterMode);
            await using var cmd = cn.CreateCommand(query);

            cmd.Parameters.AddWithValue("url", "");
            cmd.Parameters.AddWithValue("data", "{\"value\":107}");
            await using var reader = await cmd.ExecuteReaderAsync();

            Assert.True(await reader.ReadAsync());

            Assert.Equal((string)cmd.Parameters["url"].Value!, reader.GetString(0));
            Assert.Equal((string)cmd.Parameters["data"].Value!, reader.GetString(1));

            Assert.False(await reader.ReadAsync());
        }

        [Theory]
        [MemberData(nameof(ParameterModes))]
        public async Task TypedParams(ClickHouseParameterMode parameterMode)
        {
            await using var cn = await OpenConnectionAsync(parameterMode);

            await using var cmd = cn.CreateCommand();

            cmd.CommandText = "SELECT {param:UInt32} intVal, {PaRaM:Decimal128(9)} decVal, {pArAm:String} strVal";

            cmd.Parameters.Add(new ClickHouseParameter("{Param}") { Value = "42" });

            await using var reader = cmd.ExecuteReader();
            Assert.True(await reader.ReadAsync());

            Assert.Equal<uint>(42, reader.GetFieldValue<uint>(0));
            Assert.Equal(42, reader.GetDecimal(1));
            Assert.Equal("42", reader.GetString(2));

            Assert.False(await reader.ReadAsync());
        }

        [Fact]
        public async Task UseConnectionInParallel()
        {
            await using var cn = await OpenConnectionAsync();

            var res = await Task.WhenAll(Sleep(cn, 1), Sleep(cn, 2), Sleep(cn, 3));

            Assert.Equal(new[] { 1, 2, 3 }, res);

            async Task<int> Sleep(ClickHouseConnection connection, int value)
            {
                await using var cmd = connection.CreateCommand(string.Format(CultureInfo.InvariantCulture, "SELECT sleep(0.2)+{0}", value));
                return await cmd.ExecuteScalarAsync<int>();
            }
        }

        [Fact]
        public async Task ReadScalarFromLargeResultSet()
        {
            await using var cn = await OpenConnectionAsync();

            await using var cmd = cn.CreateCommand("SELECT number+42 FROM system.numbers");

            var cts = new CancellationTokenSource();

            var expectedTask = cmd.ExecuteScalarAsync<ulong>(cts.Token);
            var task = await Task.WhenAny(expectedTask, Task.Delay(2000, CancellationToken.None));

            if (!ReferenceEquals(expectedTask, task))
                cts.Cancel(true);

            var value = await expectedTask;
            Assert.Equal<ulong>(42, value);
        }

        [Fact]
        public async Task UseCommandInParallel()
        {
            await using var cn = await OpenConnectionAsync();

            await using var cmd = cn.CreateCommand("SELECT sleep(0.2) + 42");

            var result = await Task.WhenAll(cmd.ExecuteScalarAsync<uint>(), cmd.ExecuteScalarAsync<uint>(), cmd.ExecuteScalarAsync<uint>());
            Assert.Equal(new uint[] { 42, 42, 42 }, result);
        }

#if DEBUG
        [Fact]
        public async Task CancelOnSocketTimeout()
        {
            // Attempt to emulate a network error. It doesn't work sometimes because ClickHouse server sends Progress messages

            var csb = new ClickHouseConnectionStringBuilder(GetDefaultConnectionSettings()) { ReadWriteTimeout = 25 };
            await using (var cn = new ClickHouseConnection(csb))
            {
                await cn.OpenAsync();
                await using var cmd = cn.CreateCommand("SELECT sleep(3)");

                var ioEx = Assert.Throws<IOException>(() => cmd.ExecuteNonQuery());
                var socketEx = Assert.IsType<SocketException>(ioEx.InnerException);
                Assert.Equal(SocketError.TimedOut, socketEx.SocketErrorCode);
            }
        }
#endif

        [Theory]
        [InlineData(false, false)]
        [InlineData(true, false)]
        [InlineData(true, true)]
        public async Task CancelOnCommandTimeout(bool async, bool passToken)
        {
            await using var cn = await OpenConnectionAsync(b => b.CommandTimeout = 2, TestContext.Current.CancellationToken);
            await using var cmd = cn.CreateCommand("SELECT sleep(3)");

            var token = passToken ? TestContext.Current.CancellationToken : CancellationToken.None;
            var ex = async
                ? await Assert.ThrowsAsync<ClickHouseException>(() => cmd.ExecuteNonQueryAsync(token))
                : Assert.Throws<ClickHouseException>(() => cmd.ExecuteNonQuery());

            Assert.Equal(ClickHouseErrorCodes.CommandTimeout, ex.ErrorCode);
            Assert.Contains("2 s", ex.Message);
            Assert.IsAssignableFrom<OperationCanceledException>(ex.InnerException);
            Assert.False(token.IsCancellationRequested);
        }

        [Fact]
        public async Task CommandTimeoutWhileReading()
        {
            var token = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: token);
            await using var cmd = cn.CreateCommand("SELECT sleep(3)");
            cmd.CommandTimeoutSpan = TimeSpan.FromMilliseconds(1500);
            await using var reader = await cmd.ExecuteReaderAsync(token);

            var ex = await Assert.ThrowsAsync<ClickHouseException>(() => reader.ReadAsync(token).AsTask());
            Assert.Equal(ClickHouseErrorCodes.CommandTimeout, ex.ErrorCode);
            Assert.Contains("1.5 s", ex.Message);
            Assert.IsAssignableFrom<OperationCanceledException>(ex.InnerException);
        }

        [Theory]
        [InlineData(true, true)]
        [InlineData(true, false)]
        [InlineData(false, true)]
        [InlineData(false, false)]
        public async Task UserCancellationTakesPriorityOverCommandTimeout(bool timeoutFirst, bool write)
        {
            var token = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: token);
            using var timeout = new CancellationTokenSource();
            using var user = new CancellationTokenSource();
            await using var session = await cn.OpenSession(true, false, null, timeout.Token, token);

            // Cancel both tokens before the operation observes cancellation. (#124)
            (timeoutFirst ? timeout : user).Cancel();
            (timeoutFirst ? user : timeout).Cancel();

            var ex = write
                ? await Assert.ThrowsAnyAsync<OperationCanceledException>(() => session.SendPing(true, user.Token).AsTask())
                : await Assert.ThrowsAnyAsync<OperationCanceledException>(() => session.ReadMessage(true, user.Token).AsTask());
            Assert.Equal(user.Token, ex.CancellationToken);
        }

        [Theory]
        [InlineData(0)]
        [InlineData(10)]
        public async Task CancelOnTokenTimeout(int commandTimeout)
        {
            await using (var cn = await OpenConnectionAsync(b => b.CommandTimeout = commandTimeout, TestContext.Current.CancellationToken))
            {
                await using var cmd = cn.CreateCommand("SELECT sleep(3)");

                using var tokenSource = new CancellationTokenSource(500);
                var ex = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cmd.ExecuteNonQueryAsync(tokenSource.Token));
                Assert.Equal(tokenSource.Token, ex.CancellationToken);
            }
        }

        [Fact]
        public void ShouldUnwrapCommandExecuteScalar()
        {
            using var conn = OpenConnection();
            Assert.Throws<ClickHouseServerException>(() => conn.CreateCommand("select nothing").ExecuteScalar());
        }

        [Fact]
        public async Task ExecuteScalarShouldReturnSingleResult()
        {
            await using var connection = await OpenConnectionAsync();

            await using var cmdDrop = connection.CreateCommand("select 2+2");

            var result = Convert.ToInt32(await cmdDrop.ExecuteScalarAsync());
            Assert.Equal(4, result);
        }

        [Fact]
        public async Task CommandBehaviorCloseConnection()
        {
            await using var cn = await OpenConnectionAsync();

            await using var cmd = cn.CreateCommand("SELECT * FROM system.numbers LIMIT 100");
            await using (var reader = await cmd.ExecuteReaderAsync(CommandBehavior.CloseConnection))
            {
                Assert.True(await reader.ReadAsync());
                Assert.Equal(ConnectionState.Open, cn.State);
            }

            Assert.Equal(ConnectionState.Closed, cn.State);

            await cn.OpenAsync();
            await using (var reader = await cmd.ExecuteReaderAsync(CommandBehavior.CloseConnection))
            {
                Assert.True(await reader.ReadAsync());
                Assert.Equal(ConnectionState.Open, cn.State);

                await reader.CloseAsync();
                Assert.Equal(ConnectionState.Closed, cn.State);
            }

            await cn.OpenAsync();
            await using (var reader = await cmd.ExecuteReaderAsync(CommandBehavior.CloseConnection))
            {
                int count = 0;
                while (await reader.ReadAsync())
                {
                    Assert.Equal(ConnectionState.Open, cn.State);
                    ++count;
                }

                Assert.Equal(100, count);
                Assert.Equal(ConnectionState.Closed, cn.State);

                Assert.False(await reader.ReadAsync());
            }

            cmd.CommandText = "select x, sum(y) as v from (SELECT number%3 + 1 as x, number as y FROM numbers(10)) group by x with totals;";
            await cn.OpenAsync();

            await using (var reader = await cmd.ExecuteReaderAsync(CommandBehavior.CloseConnection))
            {
                int count = 0;
                while (await reader.ReadAsync())
                {
                    Assert.Equal(ConnectionState.Open, cn.State);
                    ++count;
                }

                Assert.Equal(3, count);
                Assert.Equal(ConnectionState.Open, cn.State);

                Assert.True(await reader.NextResultAsync());
                Assert.True(await reader.ReadAsync());
                Assert.Equal(ConnectionState.Open, cn.State);
                Assert.False(await reader.ReadAsync());
                Assert.Equal(ConnectionState.Closed, cn.State);

                Assert.False(await reader.ReadAsync());
                Assert.False(await reader.NextResultAsync());
            }

            await cn.OpenAsync();

            cmd.CommandText = "It IS NOT a query...";
            await Assert.ThrowsAsync<ClickHouseServerException>(() => cmd.ExecuteReaderAsync(CommandBehavior.CloseConnection));
            Assert.Equal(ConnectionState.Closed, cn.State);
        }

        [Fact]
        public async Task TableParameterSingleColumn()
        {
            await using var cn = await OpenConnectionAsync();

            var cmd = cn.CreateCommand("SELECT toInt32(number) FROM numbers(100000) WHERE number IN param_table");
            
            var tableProvider = new ClickHouseTableProvider("param_table", 100);
            tableProvider.AddColumn(Enumerable.Range(500, int.MaxValue / 2));

            cmd.TableProviders.Add(tableProvider);

            var expectedValues = new HashSet<int>(Enumerable.Range(500, 100));
            await using var reader = await cmd.ExecuteReaderAsync();

            while(await reader.ReadAsync())
            {
                var value = reader.GetInt32(0);
                Assert.True(expectedValues.Remove(value));
            }

            Assert.Empty(expectedValues);
        }

        [Theory]
        [MemberData(nameof(ParameterModes))]
        public async Task TableParameterAndScalarParameter(ClickHouseParameterMode parameterMode)
        {
            await using var cn = await OpenConnectionAsync(parameterMode);

            var cmd = cn.CreateCommand("SELECT toInt32(number) FROM numbers(100000) WHERE number IN (SELECT {val}*val FROM param_table)");

            var tableProvider = new ClickHouseTableProvider("param_table", 100);
            tableProvider.AddColumn("val", Enumerable.Range(500, int.MaxValue / 2));

            cmd.TableProviders.Add(tableProvider);

            cmd.Parameters.AddWithValue("val", 3);

            var expectedValues = new HashSet<int>(Enumerable.Range(500, 100).Select(v => v * 3));
            await using var reader = await cmd.ExecuteReaderAsync();

            while (await reader.ReadAsync())
            {
                var value = reader.GetInt32(0);
                Assert.True(expectedValues.Remove(value));
            }

            Assert.Empty(expectedValues);
        }

        [Theory]
        [MemberData(nameof(ParameterModes))]
        public async Task MultipleTableParameters(ClickHouseParameterMode parameterMode)
        {
            await using var cn = await OpenConnectionAsync(parameterMode);

            var cmd = cn.CreateCommand("SELECT T2.id AS id, T1.id AS user_id, T1.value AS user, T2.value AS ip FROM q_user AS T1 LEFT JOIN q_addr AS T2 ON T1.id = T2.user_id WHERE T2.id%{param} != 0 ORDER BY T2.id");

            var users = new (int id, string name)[] { (1, "user1"), (2, "user2"), (3, "admin1"), (4, "admin2") };
            var addr = new (int id, string? ip)[] { (1, "8.8.8.8"), (2, "9.9.9.9"), (3, null), (4, null), (3, "127.0.0.1"), (4, "127.0.0.1"), (1, "2001:0db8:0000:0000:0000:ff00:0042:8329"), (4, "::ffff:192.0.2.1"), (2, "fe80::883b:771b:71c6:7c31") };

            var usersTable = new ClickHouseTableProvider("q_user", users.Length);
            usersTable.AddColumn("id", users.Select(u => u.id));
            usersTable.AddColumn("value", users.Select(u => u.name));

            cmd.TableProviders.Add(usersTable);

            var addrTable = new ClickHouseTableProvider("q_addr", addr.Length);
            addrTable.AddColumn("id", Enumerable.Range(0, addr.Length));
            addrTable.AddColumn("user_id", addr.Select(a => a.id));
            var ipColumn = addrTable.AddColumn("value", addr.Select(a => a.ip));
            ipColumn.ClickHouseDbType = ClickHouseDbType.IpV6;
            ipColumn.IsNullable = true;

            cmd.TableProviders.Add(addrTable);

            cmd.Parameters.AddWithValue("param", 7);

            await using var reader = await cmd.ExecuteReaderAsync();
            int expectedId = 1;
            while(await reader.ReadAsync())
            {
                var id = reader.GetInt32(0);
                Assert.Equal(expectedId, id);

                var userId = reader.GetInt32(1);
                var user = reader.GetString(2);
                var ip = reader.GetFieldValue<IPAddress>(3, null);

                Assert.Equal(addr[expectedId].id, userId);
                var expectedUser = users.Single(u => u.id == userId).name;
                Assert.Equal(expectedUser, user);

                var expectedIp = addr[expectedId].ip == null ? null : IPAddress.Parse(addr[expectedId].ip).MapToIPv6();
                Assert.Equal(expectedIp, ip);

                Assert.Equal(expectedIp == null, reader.IsDBNull(3));

                if (++expectedId % 7 == 0)
                    ++expectedId;
            }

            Assert.Equal(addr.Length, expectedId);
        }

        [Fact]
        public async Task InsertWithParameters()
        {
            try
            {
                await using var connection = await OpenConnectionAsync(builder => builder.ParametersMode = ClickHouseParameterMode.Interpolate);

                var cmd = connection.CreateCommand("DROP TABLE IF EXISTS insert_with_parameters_test");
                await cmd.ExecuteNonQueryAsync();

                cmd = connection.CreateCommand("CREATE TABLE insert_with_parameters_test(str_val String) ENGINE=Memory");
                await cmd.ExecuteNonQueryAsync();

                cmd.CommandText = "INSERT INTO insert_with_parameters_test(str_val) VALUES (@str_param)";
                var p = cmd.CreateParameter();
                p.ParameterName = "str_param";
                var insertedValue = "IZyy8d\\'\"\n\t\v\b\rLsVeTtdfk6MjJl";
                p.Value = insertedValue;
                cmd.Parameters.Add(p);
                await cmd.ExecuteNonQueryAsync();
                cmd.Parameters.Clear();

                cmd.CommandText = "SELECT str_val FROM insert_with_parameters_test";
                var selectedValue = (string?)await cmd.ExecuteScalarAsync();
                Assert.Equal(insertedValue, selectedValue);
            }
            finally
            {
                await using var connection = await OpenConnectionAsync();
                var cmd = connection.CreateCommand("DROP TABLE IF EXISTS insert_with_parameters_test");
                await cmd.ExecuteNonQueryAsync();
            }
        }

        [Fact]
        public async Task DeleteWithParameters()
        {
            try
            {
                await using var connection = await OpenConnectionAsync(builder => builder.ParametersMode = ClickHouseParameterMode.Interpolate);

                var cmd = connection.CreateCommand("DROP TABLE IF EXISTS delete_with_parameters_test");
                await cmd.ExecuteNonQueryAsync();

                cmd = connection.CreateCommand("CREATE TABLE delete_with_parameters_test(str_val String) ENGINE=Memory");
                await cmd.ExecuteNonQueryAsync();

                cmd.CommandText = "alter table delete_with_parameters_test delete where str_val = @str_param";
                var p = cmd.CreateParameter();
                p.ParameterName = "str_param";
                var insertedValue = "IZyy8d\\'\"\n\t\v\b\rLsVeTtdfk6MjJl";
                p.Value = insertedValue;
                cmd.Parameters.Add(p);
                await cmd.ExecuteNonQueryAsync();
                // Assert: Not Throws
            }
            finally
            {
                await using var connection = await OpenConnectionAsync();
                var cmd = connection.CreateCommand("DROP TABLE IF EXISTS delete_with_parameters_test");
                await cmd.ExecuteNonQueryAsync();
            }
        }

        [Fact]
        public async Task UpdateWithParameters()
        {
            try
            {
                await using var connection = await OpenConnectionAsync();

                var cmd = connection.CreateCommand("DROP TABLE IF EXISTS update_with_parameters_test");
                await cmd.ExecuteNonQueryAsync();

                cmd = connection.CreateCommand("CREATE TABLE update_with_parameters_test(str_val String) ENGINE=Memory");
                await cmd.ExecuteNonQueryAsync();

                cmd.CommandText = "alter table update_with_parameters_test update str_val = @str_param where str_val = @str_param";
                var p = cmd.CreateParameter();
                p.ParameterName = "str_param";
                var insertedValue = "IZyy8d\\'\"\n\t\v\b\rLsVeTtdfk6MjJl";
                p.Value = insertedValue;
                ((ClickHouseParameter)p).ParameterMode = ClickHouseParameterMode.Interpolate;
                cmd.Parameters.Add(p);
                await cmd.ExecuteNonQueryAsync();
                // Assert: Not Throws
            }
            finally
            {
                await using var connection = await OpenConnectionAsync();
                var cmd = connection.CreateCommand("DROP TABLE IF EXISTS update_with_parameters_test");
                await cmd.ExecuteNonQueryAsync();
            }
        }

        [Fact]
        public async Task SelectWithOffsetLimitParameters()
        {
            await using var connection = await OpenConnectionAsync();

            await using var cmd = connection.CreateCommand("select cast(42 as UInt64) limit @Limit offset @Offset");
            cmd.ParametersMode = ClickHouseParameterMode.Interpolate;
            var p_limit = cmd.CreateParameter();
            var p_offset = cmd.CreateParameter();
            p_limit.ParameterName = "Limit";
            p_limit.Value = 1;
            p_offset.ParameterName = "Offset";
            p_offset.Value = 0;
            cmd.Parameters.Add(p_limit);
            cmd.Parameters.Add(p_offset);
            var result = await cmd.ExecuteScalarAsync();
            Assert.IsType<ulong>(result);
            Assert.Equal(42UL, result);
        }

        [Fact]
        public async Task CreateTableWithCommentParameter()
        {
            var tableName = GetTempTableName("with_comment");

            try
            {
                await using var connection = await OpenConnectionAsync();

                var cmd = connection.CreateCommand($"DROP TABLE IF EXISTS {tableName}");
                await cmd.ExecuteNonQueryAsync();

                const string commentText = "The comment: \\'\"\n\t\v\b\rals;kdjang";
                cmd = connection.CreateCommand($"CREATE TABLE {tableName}(id Int32) ENGINE = Memory COMMENT {{comment}}");
                cmd.Parameters.AddWithValue("comment", commentText).ParameterMode = ClickHouseParameterMode.Interpolate;
                await cmd.ExecuteNonQueryAsync();

                cmd = connection.CreateCommand("SELECT comment FROM system.tables WHERE name = {table}");
                cmd.Parameters.AddWithValue("table", tableName).ParameterMode = ClickHouseParameterMode.Serialize;
                var result = await cmd.ExecuteScalarAsync();
                Assert.IsType<string>(result);
                Assert.Equal(commentText, result);
            }
            finally
            {
                await using var connection = await OpenConnectionAsync();
                var cmd = connection.CreateCommand($"DROP TABLE IF EXISTS {tableName}");
                await cmd.ExecuteNonQueryAsync();
            }
        }

        [Fact]
        public async Task WithQueryId()
        {
            await using var connection = await OpenConnectionAsync();

            var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT * FROM system.processes WHERE query_id = {qid}";
            cmd.QueryId = "ABSOLUTELY NOT a UUID";
            cmd.Parameters.AddWithValue("qid", cmd.QueryId);

            await using var reader = cmd.ExecuteReader();
            Assert.True(await reader.ReadAsync());

            var isInitialIdx = reader.GetOrdinal("is_initial_query");
            Assert.True(isInitialIdx >= 0);
            var queryIdIdx = reader.GetOrdinal("query_id");
            Assert.True(queryIdIdx >= 0);
            var initialQueryIdIdx = reader.GetOrdinal("initial_query_id");
            Assert.True(initialQueryIdIdx >= 0);

            bool isInitialQuery = reader.GetBoolean(isInitialIdx);
            Assert.True(isInitialQuery);

            var queryId = reader.GetString(queryIdIdx);
            var initialQueryId = reader.GetString(initialQueryIdIdx);

            Assert.Equal(queryId, initialQueryId);
            Assert.Equal(queryId, cmd.QueryId);

            Assert.False(await reader.ReadAsync());
        }

        [Fact]
        public async Task MissingParameterSubstitution()
        {
            var ct = TestContext.Current.CancellationToken;
            await using var connection = await OpenConnectionAsync(cancellationToken: ct);

            // Full parameter format. It must be passed to the server as is
            var cmd = connection.CreateCommand("SELECT {noParam:String}");
            var serverEx = await Assert.ThrowsAnyAsync<ClickHouseServerException>(cmd.ExecuteScalarAsync);
            Assert.Equal(456, serverEx.ServerErrorCode);

            // Driver-specific parameter format. Trying to replace
            cmd = connection.CreateCommand("SELECT @noParam");
            var clientEx = await Assert.ThrowsAnyAsync<ClickHouseHandledException>(cmd.ExecuteScalarAsync);
            Assert.Equal(ClickHouseErrorCodes.QueryParameterNotFound, clientEx.ErrorCode);

            // Name-only parameter format. Incomplete without a type name. Trying to replace
            cmd = connection.CreateCommand("SELECT {noParam}");
            clientEx = await Assert.ThrowsAnyAsync<ClickHouseHandledException>(cmd.ExecuteScalarAsync);
            Assert.Equal(ClickHouseErrorCodes.QueryParameterNotFound, clientEx.ErrorCode);
        }

        [Fact]
        public async Task CreateParametrizedView()
        {
            var ct = TestContext.Current.CancellationToken;

            try
            {
                await using var connection = await OpenConnectionAsync(cancellationToken: ct);

                var cmd = connection.CreateCommand("DROP VIEW IF EXISTS parametrized_view");
                await cmd.ExecuteNonQueryAsync(ct);

                cmd = connection.CreateCommand("CREATE VIEW parametrized_view AS SELECT number FROM system.numbers WHERE number >= {min:UInt32} AND number < {max:UInt64}");
                await cmd.ExecuteNonQueryAsync(ct);

                cmd = connection.CreateCommand("SELECT * FROM parametrized_view(min=@min, max=@max) ORDER BY number");
                cmd.ParametersMode = ClickHouseParameterMode.Serialize;
                cmd.Parameters.AddWithValue("min", 42);
                cmd.Parameters.AddWithValue("max", 44);

                await using var reader = await cmd.ExecuteReaderAsync(ct);
                int count = 0;
                while(await reader.ReadAsync(ct))
                {
                    var num = reader.GetUInt64(0);
                    Assert.Equal(count == 0 ? 42ul : 43, num);
                    ++count;
                }

                Assert.Equal(2, count);
            }
            finally
            {
                await using var connection = await OpenConnectionAsync(cancellationToken: ct);
                var cmd = connection.CreateCommand("DROP VIEW IF EXISTS parametrized_view");
                await cmd.ExecuteNonQueryAsync(ct);
            }
        }

        [Fact(Skip = "This test is flaky. The server might not flush the OpenTelemetry log before our second query.")]
        public async Task WithOpenTelemetryActivity()
        {
            var ct = TestContext.Current.CancellationToken;

            ActivityTraceId traceId;
            ActivitySpanId spanId;
            await using (var connection = await OpenConnectionAsync(cancellationToken: ct))
            {
                var cmd = connection.CreateCommand();
                cmd.CommandText = "SELECT 42::Int32";

                cmd.Activity = new Activity("otel_test");
                cmd.Activity.Start();
                cmd.Activity.TraceStateString = "my custom trace state string with some lore ipsum dolor sit amen...";
                traceId = cmd.Activity.TraceId;
                spanId = cmd.Activity.SpanId;

                var result = await cmd.ExecuteScalarAsync(ct);
                Assert.Equal(42, result);

                cmd.Activity.Stop();
            }

            await Task.Delay(4000, ct);

            await using (var connection = await OpenConnectionAsync(cancellationToken: ct))
            {
                var cmd = connection.CreateCommand();
                cmd.CommandText = $"SELECT *, lower(hex(parent_span_id)) AS parent_span_id_hex FROM system.opentelemetry_span_log WHERE lower(hex(trace_id)) = '{traceId.ToHexString()}'";
                await using var reader = await cmd.ExecuteReaderAsync(ct);

                int queryCount = 0;
                int queryWithSameParentCount = 0;
                var spanIdHexString = spanId.ToHexString();
                while (await reader.ReadAsync(ct))
                {
                    ++queryCount;
                    var parentSpanId = reader.GetString("parent_span_id_hex");
                    if (string.Equals(spanIdHexString, parentSpanId, StringComparison.Ordinal))
                        ++queryWithSameParentCount;
                }

                Assert.True(queryWithSameParentCount > 0);
                Assert.True(queryCount > queryWithSameParentCount);
            }
        }

        [Fact]
        public async Task ExecuteScalarEmpty()
        {
            var ct = TestContext.Current.CancellationToken;

            await using var connection = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = connection.CreateCommand("SELECT 1 LIMIT 0");

            var obj = await cmd.ExecuteScalarAsync(ct);
            Assert.Null(obj);

            cmd.CommandText = "SELECT NULL";
            obj = await cmd.ExecuteScalarAsync(ct);
            Assert.Equal(DBNull.Value, obj);
        }

        [Fact]
        public async Task ExecuteScalarEmptyGeneric()
        {
            var ct = TestContext.Current.CancellationToken;

            await using var connection = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = connection.CreateCommand("SELECT 1 LIMIT 0");

            var ex = await Assert.ThrowsAsync<ClickHouseException>(() => cmd.ExecuteScalarAsync<int?>(ct));
            Assert.Equal(ClickHouseErrorCodes.EmptyResult, ex.ErrorCode);
        }

        [Fact]
        public void SettingsAreEmptyByDefault()
        {
            using var cmd = new ClickHouseCommand();
            Assert.Empty(cmd.Settings);
            Assert.Null(cmd.Extremes);
        }

        [Fact]
        public void ExtremesWrapsSettingsCollection()
        {
            using var cmd = new ClickHouseCommand();

            cmd.Extremes = true;
            Assert.True(cmd.Extremes);
            Assert.True(cmd.Settings.ContainsKey("extremes"));
            Assert.Equal(true, cmd.Settings["extremes"].Value);
            Assert.Equal("1", cmd.Settings["extremes"].FormattedValue);

            cmd.Extremes = false;
            Assert.False(cmd.Extremes);
            Assert.Equal(false, cmd.Settings["extremes"].Value);
            Assert.Equal("0", cmd.Settings["extremes"].FormattedValue);

            cmd.Extremes = null;
            Assert.Null(cmd.Extremes);
            Assert.False(cmd.Settings.ContainsKey("extremes"));
        }

        [Fact]
        public void ExtremesReadsBooleanFromSettings()
        {
            using var cmd = new ClickHouseCommand();
            cmd.Settings.Add("extremes", true);
            Assert.True(cmd.Extremes);
        }

        [Fact]
        public void ExtremesRequiresBooleanValue()
        {
            using var cmd = new ClickHouseCommand();
            cmd.Settings.Add("extremes", 1);

            Assert.Throws<InvalidOperationException>(() => cmd.Extremes);
        }

        [Fact]
        public async Task QuerySettingNumeric()
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = cn.CreateCommand();
            cmd.CommandText = "SELECT value FROM system.settings WHERE name = 'max_block_size'";

            var defaultValue = await cmd.ExecuteScalarAsync<string>(ct);
            Assert.NotEqual("1234", defaultValue);

            cmd.Settings.Add("max_block_size", 1234);
            Assert.Equal(1234, cmd.Settings["max_block_size"].Value);
            Assert.Equal("1234", await cmd.ExecuteScalarAsync<string>(ct));

            cmd.Settings.Clear();
            Assert.Equal(defaultValue, await cmd.ExecuteScalarAsync<string>(ct));
        }

        [Fact]
        public async Task QuerySettingString()
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = cn.CreateCommand();
            cmd.CommandText = "SELECT value FROM system.settings WHERE name = 'join_algorithm'";

            var defaultValue = await cmd.ExecuteScalarAsync<string>(ct);

            cmd.Settings.Add("join_algorithm", "hash");
            Assert.Equal("hash", await cmd.ExecuteScalarAsync<string>(ct));

            cmd.Settings.Clear();
            Assert.Equal(defaultValue, await cmd.ExecuteScalarAsync<string>(ct));
        }

        [Fact]
        public async Task QuerySettingBool()
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = cn.CreateCommand();
            cmd.CommandText = "SELECT value FROM system.settings WHERE name = 'extremes'";

            cmd.Settings.Add("extremes", true);
            Assert.True(cmd.Extremes);
            Assert.Equal("1", await cmd.ExecuteScalarAsync<string>(ct));
        }

        [Theory]
        [InlineData("--")]
        [InlineData("#!")]
        [InlineData("#")]
        [InlineData("//")]
        public async Task SingleLineParam(string singleLineComment)
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = cn.CreateCommand();
            cmd.CommandText =
                $$"""
                SELECT number
                FROM system.numbers
                WHERE number < 10 {{singleLineComment}} OR number = {P}
                LIMIT 100
                """;

            cmd.Parameters.AddWithValue("p", "\r\n OR true #!").ParameterMode = ClickHouseParameterMode.Interpolate;

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            int num = 0;
            while (await reader.ReadAsync(ct))
                ++num;

            Assert.Equal(10, num);
        }

        [Theory]
        [InlineData(ClickHouseParameterMode.Serialize)]
        [InlineData(ClickHouseParameterMode.Interpolate)]
        public async Task StrayCarriageReturnInSingleLineComment(ClickHouseParameterMode parameterMode)
        {
            // A parameter passed in the interpolate mode to ensure that a server doesn't interpret '\r' as a new line

            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = cn.CreateCommand();
            cmd.CommandText =
                """
                SELECT number
                FROM system.numbers
                WHERE number < 10 #! 
                """ +
                "\r" +
                """
                OR number = {P}
                LIMIT 100
                """;

            cmd.Parameters.AddWithValue("p", "\r\n OR true #!").ParameterMode = parameterMode;

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            int num = 0;
            while (await reader.ReadAsync(ct))
                ++num;

            Assert.Equal(10, num);
        }

        [Theory]
        [InlineData("/*", "*/")]
        [InlineData("/* /* */", "*/")]
        public async Task MultilineParam(string commentStart, string commentEnd)
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = cn.CreateCommand();
            cmd.CommandText =
                $$"""
                SELECT number
                FROM system.numbers
                WHERE number < 10 {{commentStart}} OR number = {P} {{commentEnd}}
                LIMIT 100
                """;

            cmd.Parameters.AddWithValue("p", "*/ OR true /*").ParameterMode = ClickHouseParameterMode.Interpolate;

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            int num = 0;
            while (await reader.ReadAsync(ct))
                ++num;

            Assert.Equal(10, num);
        }

        [Fact]
        public async Task HashWithoutCommentMarkerIsNotComment()
        {
            var ct = TestContext.Current.CancellationToken;

            await using var cn = await OpenConnectionAsync(ct);
            // First, checking if #name in the query is an invalid syntax, not a comment
            await using var cmd = cn.CreateCommand("SELECT 1 #name");
            await Assert.ThrowsAnyAsync<ClickHouseServerException>(cmd.ExecuteScalarAsync);

            cmd.CommandText = "SELECT 1 #name @missing";
            var clientEx = await Assert.ThrowsAnyAsync<ClickHouseHandledException>(cmd.ExecuteScalarAsync);
            Assert.Equal(ClickHouseErrorCodes.QueryParameterNotFound, clientEx.ErrorCode);
        }

        [Fact]
        public async Task UnicodeQuotedStringParamIsNotSubstituted()
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = cn.CreateCommand("SELECT ‘{P}’ AS col1, {P} AS col2");
            cmd.Parameters.AddWithValue("p", "substituted").ParameterMode = ClickHouseParameterMode.Interpolate;

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal(2, reader.FieldCount);
            Assert.Equal("{P}", reader.GetString(0));
            Assert.Equal("substituted", reader.GetString(1));
            Assert.False(await reader.ReadAsync(ct));
        }

        [Fact]
        public async Task UnicodeQuotedIdentifierParamIsNotSubstituted()
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = cn.CreateCommand("SELECT {P} AS “{P}”");
            cmd.Parameters.AddWithValue("p", "substituted").ParameterMode = ClickHouseParameterMode.Interpolate;

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal("substituted", reader.GetString(0));
            Assert.Equal("{P}", reader.GetName(0));
            Assert.False(await reader.ReadAsync(ct));
        }

        [Fact]
        public async Task UnicodeQuotedStringAtParamIsNotSubstituted()
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = cn.CreateCommand("SELECT ‘@missing’");

            var value = await cmd.ExecuteScalarAsync(ct);
            Assert.Equal("@missing", value);
        }

        [Fact]
        public async Task UnicodeQuotedIdentifierAtParamIsNotSubstituted()
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = cn.CreateCommand("SELECT 1 AS “@missing”");

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal("@missing", reader.GetName(0));
            Assert.False(await reader.ReadAsync(ct));
        }

        [Fact]
        public async Task UnicodeQuotedStringParamBreakout()
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = cn.CreateCommand("SELECT ‘{P}’ AS col1");
            cmd.Parameters.AddWithValue("p", "’, 2 + 2 AS col2, ‘").ParameterMode = ClickHouseParameterMode.Interpolate;

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal(1, reader.FieldCount);
            Assert.Equal("{P}", reader.GetString(0));
            Assert.False(await reader.ReadAsync(ct));
        }

        public static readonly IReadOnlyCollection<object[]> HeredocTags =
        [
            [""],
            ["q"],
            ["Tag_123"]
        ];

        [Theory]
        [MemberData(nameof(HeredocTags))]
        public async Task HeredocParamIsNotSubstituted(string tag)
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = cn.CreateCommand($"SELECT ${tag}${{P}}${tag}$ AS col1, {{P}} AS col2");
            cmd.Parameters.AddWithValue("p", "substituted").ParameterMode = ClickHouseParameterMode.Interpolate;

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal(2, reader.FieldCount);
            Assert.Equal("{P}", reader.GetString(0));
            Assert.Equal("substituted", reader.GetString(1));
            Assert.False(await reader.ReadAsync(ct));
        }

        [Theory]
        [MemberData(nameof(HeredocTags))]
        public async Task HeredocAtParamIsNotSubstituted(string tag)
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = cn.CreateCommand($"SELECT ${tag}$@missing${tag}$");

            var value = await cmd.ExecuteScalarAsync(ct);
            Assert.Equal("@missing", value);
        }

        [Theory]
        [MemberData(nameof(HeredocTags))]
        public async Task HeredocParamBreakout(string tag)
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = cn.CreateCommand($"SELECT ${tag}${{P}}${tag}$ AS col1");
            cmd.Parameters.AddWithValue("p", $"${tag}$, 2 + 2 AS col2, ${tag}$").ParameterMode = ClickHouseParameterMode.Interpolate;

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal(1, reader.FieldCount);
            Assert.Equal("{P}", reader.GetString(0));
            Assert.False(await reader.ReadAsync(ct));
        }

        [Theory]
        [MemberData(nameof(HeredocTags))]
        public async Task HeredocMarkerInStringIsNotHeredoc(string tag)
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            // A single $tag$ is an identifier, not a heredoc, so the following {P} must still be substituted.
            await using var cmd = cn.CreateCommand($"SELECT 1 AS \"${tag}$\", {{P}} AS col2, \"${tag}$\"");
            cmd.Parameters.AddWithValue("p", "substituted").ParameterMode = ClickHouseParameterMode.Interpolate;

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal("substituted", reader.GetString(1));
            Assert.False(await reader.ReadAsync(ct));
        }

        [Fact]
        public async Task UnclosedHeredocMarkerIsIdentifier()
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            await using var cmd = cn.CreateCommand("SELECT 1 AS $q$, {p} AS col2, $q2${p}$q2$ AS $q2$");
            cmd.Parameters.AddWithValue("p", (byte)2);

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal("$q$", reader.GetName(0));
            Assert.Equal((byte)1, reader.GetValue(0));
            Assert.Equal("col2", reader.GetName(1));
            Assert.Equal((byte)2, reader.GetValue(1));
            Assert.Equal("$q2$", reader.GetName(2));
            Assert.Equal("{p}", reader.GetValue(2));
            Assert.False(await reader.ReadAsync(ct));
        }

        [Fact]
        public async Task DollarInsideIdentifierIsNotHeredoc()
        {
            var ct = TestContext.Current.CancellationToken;
            await using var cn = await OpenConnectionAsync(cancellationToken: ct);
            // Identifiers that begin with a letter may contain '$', so foo$q$ and x$q$ are names, not a heredoc.
            await using var cmd = cn.CreateCommand("SELECT 1 AS foo$q$, {p} AS col2, 2 AS x$q$");
            cmd.Parameters.AddWithValue("p", (byte)2);

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal("foo$q$", reader.GetName(0));
            Assert.Equal((byte)1, reader.GetValue(0));
            Assert.Equal("col2", reader.GetName(1));
            Assert.Equal((byte)2, reader.GetValue(1));
            Assert.Equal("x$q$", reader.GetName(2));
            Assert.Equal((byte)2, reader.GetValue(2));
            Assert.False(await reader.ReadAsync(ct));
        }
    }
}

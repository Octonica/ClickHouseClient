#region License Apache 2.0
/* Copyright 2019-2021, 2023-2024, 2026 Octonica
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
using System.Diagnostics;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Octonica.ClickHouseClient.Exceptions;
using Octonica.ClickHouseClient.Protocol;
using Octonica.ClickHouseClient.Types;
using Octonica.ClickHouseClient.Utils;

namespace Octonica.ClickHouseClient
{
    internal sealed class ClickHouseTcpClient : IDisposable
    {
        private readonly SemaphoreSlim _semaphore = new SemaphoreSlim(1, 1);

        private readonly TcpClient _client;
        private readonly ClickHouseConnectionSettings _settings;
        private IClickHouseTypeInfoProvider _typeInfoProvider;
        private readonly ClickHouseBinaryProtocolReader _reader;
        private readonly ClickHouseBinaryProtocolWriter _writer;
        private readonly SslStream? _sslStream;

        private Exception? _unhandledException;
        private int _state;
        private volatile int _syncSessionOwnerThreadId;

        public ClickHouseTcpClientState State => (ClickHouseTcpClientState)_state;

        internal bool HasSynchronousSessionOnCurrentThread
        {
            get
            {
                var ownerThreadId = _syncSessionOwnerThreadId;
                return ownerThreadId != 0 && ownerThreadId == Environment.CurrentManagedThreadId;
            }
        }

        public ClickHouseServerInfo ServerInfo { get; private set; }

        public ClickHouseTcpClient(
            TcpClient client,
            ClickHouseBinaryProtocolReader reader,
            ClickHouseBinaryProtocolWriter writer,
            ClickHouseConnectionSettings settings,
            ClickHouseServerInfo serverInfo,
            IClickHouseTypeInfoProvider typeInfoProvider,
            SslStream? sslStream)
        {
            _reader = reader ?? throw new ArgumentNullException(nameof(reader));
            _writer = writer ?? throw new ArgumentNullException(nameof(writer));
            _client = client ?? throw new ArgumentNullException(nameof(client));
            _settings = settings ?? throw new ArgumentNullException(nameof(settings));
            ServerInfo = serverInfo;
            _typeInfoProvider = typeInfoProvider;
            _sslStream = sslStream;
        }

        public async ValueTask<Session> OpenSession(bool async, bool waitIfBusy, IClickHouseSessionExternalResources? externalResources, CancellationToken sessionCancellationToken, CancellationToken cancellationToken, TimeSpan commandTimeout = default)
        {
            var state = (ClickHouseTcpClientState)_state;
            if (state != ClickHouseTcpClientState.Failed)
            {
                try
                {
                    if (!async && !waitIfBusy)
                    {
                        // A second synchronous call on the thread that holds the session can only deadlock. (#59)
                        if (HasSynchronousSessionOnCurrentThread)
                            throw CreateOperationInProgressException();
                    }

                    var acquired = true;
                    if (!waitIfBusy && _settings.BusyConnectionMode == ClickHouseBusyConnectionMode.Throw)
                    {
                        acquired = async
                            ? await _semaphore.WaitAsync(0, cancellationToken)
                            : _semaphore.Wait(0, cancellationToken);
                    }
                    else if (async)
                    {
                        await _semaphore.WaitAsync(cancellationToken);
                    }
                    else
                    {
                        _semaphore.Wait(cancellationToken);
                    }

                    if (!acquired)
                        throw CreateOperationInProgressException();

                    _syncSessionOwnerThreadId = async ? 0 : Environment.CurrentManagedThreadId;

                    var previousState = (ClickHouseTcpClientState)Interlocked.CompareExchange(ref _state, (int)ClickHouseTcpClientState.Active, (int)ClickHouseTcpClientState.Ready);
                    Debug.Assert(previousState != ClickHouseTcpClientState.Active);
                    state = previousState == ClickHouseTcpClientState.Ready ? ClickHouseTcpClientState.Active : previousState;
                }
                catch (ObjectDisposedException)
                {
                    // Reading an actual state without modification of field _state
                    state = (ClickHouseTcpClientState)Interlocked.CompareExchange(ref _state, (int)state, (int)state);
                    if (state != ClickHouseTcpClientState.Failed)
                        throw;
                }
            }

            if (state == ClickHouseTcpClientState.Failed)
            {
                if (_unhandledException != null)
                    throw new ClickHouseException(ClickHouseErrorCodes.InvalidConnectionState, "Connection is broken.", _unhandledException);

                throw new ClickHouseException(ClickHouseErrorCodes.InvalidConnectionState, "Connection is broken.");
            }

            try
            {
                return new Session(this, externalResources, sessionCancellationToken, commandTimeout);
            }
            catch
            {
                _syncSessionOwnerThreadId = 0;
                _semaphore.Release();
                throw;
            }
        }

        // Closes the client without acquiring the session. The client is marked as failed rather than merely disposed,
        // so a thread waiting for the session gets "Connection is broken." instead of ObjectDisposedException.
        internal void Abort()
        {
            SetFailed(null);
        }

        private static ClickHouseException CreateOperationInProgressException()
        {
            return new ClickHouseException(
                ClickHouseErrorCodes.OperationInProgress,
                "A command is already in progress on this connection. Close the current data reader or column writer before executing another command on the same connection.");
        }

        private bool TryInterceptMessage(IServerMessage message)
        {
            switch (message.MessageCode)
            {
                case ServerMessageCode.TimezoneUpdate:
                    var timezone = ((ServerTimeZoneUpdateMessage)message).Timezone;
                    if (string.Equals(timezone, ServerInfo.Timezone, StringComparison.Ordinal))
                        return true;

                    var updServerInfo = ServerInfo.WithTimezone(timezone);
                    _typeInfoProvider = _typeInfoProvider.Configure(updServerInfo);
                    ServerInfo = updServerInfo;
                    return true;

                default:
                    return false;
            }
        }

        private void SetFailed(Exception? unhandledException)
        {
            Dispose(false);
            _unhandledException = unhandledException;
            // 'Failed' is the terminal state. Plain assignment should work just as well as interlocked operations.
            _state = (int)ClickHouseTcpClientState.Failed;
        }

        public void Dispose()
        {
            Dispose(true);
        }

        private void Dispose(bool disposing)
        {
            _semaphore.Dispose();
            _reader.Dispose();
            _writer.Dispose();
            _sslStream?.Dispose();

            // The disposed TcpClient returns null for Client
            _client.Client?.Close(disposing ? 1 : 0);
            _client.Dispose();
        }

        public sealed class Session : IDisposable, IAsyncDisposable
        {
            private readonly ClickHouseTcpClient _client;
            private readonly IClickHouseSessionExternalResources? _externalResources;
            private readonly CancellationToken _sessionCancellationToken;
            private readonly TimeSpan _commandTimeout;

            public IClickHouseTypeInfoProvider TypeInfoProvider => _client._typeInfoProvider;

            public ClickHouseServerInfo ServerInfo => _client.ServerInfo;

            public bool IsDisposed { get; private set; }

            public bool IsFailed => _client.State == ClickHouseTcpClientState.Failed;

            public Session(ClickHouseTcpClient client, IClickHouseSessionExternalResources? externalResources, CancellationToken sessionCancellationToken, TimeSpan commandTimeout)
            {
                _client = client;
                _externalResources = externalResources;
                _sessionCancellationToken = sessionCancellationToken;
                _commandTimeout = commandTimeout;
            }

            public async ValueTask<ClientQueryMessage> SendQuery(
                ClientQueryMessage.Builder messageBuilder,
                IReadOnlyCollection<IClickHouseTableWriter>? tables,
                bool async,
                CancellationToken cancellationToken)
            {
                CheckDisposed();

                var writer = _client._writer;
                ClientQueryMessage queryMessage;
                try
                {
                    var settings = _client._settings;

                    messageBuilder.ClientName = settings.ClientName;
                    messageBuilder.ClientVersion = settings.ClientVersion;
                    messageBuilder.Host = settings.Host;
                    messageBuilder.RemoteAddress = ((IPEndPoint?) _client._client.Client.RemoteEndPoint)?.ToString();
                    messageBuilder.ProtocolRevision = _client.ServerInfo.Revision;
                    messageBuilder.CompressionEnabled = _client._settings.Compress;

                    queryMessage = messageBuilder.Build();
                    if (queryMessage.Settings != null)
                    {
                        if (_client.ServerInfo.Revision < ClickHouseProtocolRevisions.MinRevisionWithSettingsSerializedAsStrings)
                        {
                            throw new ClickHouseException(
                                ClickHouseErrorCodes.ProtocolRevisionNotSupported,
                                $"Query settings are not supported. Current protocol revision is {_client.ServerInfo.Revision}. Minimal required protocol revision is {ClickHouseProtocolRevisions.MinRevisionWithSettingsSerializedAsStrings}.");
                        }
                    }

                    queryMessage.Write(writer);

                    if (tables != null)
                    {
                        foreach (var table in tables)
                            WriteTable(table);
                    }

                    WriteTable(ClickHouseEmptyTableWriter.Instance);
                }
                catch (Exception ex)
                {
                    writer.Discard();
                    throw ClickHouseHandledException.Wrap(ex);
                }

                await WithCancellationToken(cancellationToken, ct => writer.Flush(async, ct));

                return queryMessage;
            }

            public async ValueTask SendQuery(ClientQueryMessage queryMessage, bool async, CancellationToken cancellationToken)
            {
                CheckDisposed();

                var writer = _client._writer;
                try
                {
                    queryMessage.Write(writer);
                    WriteTable(ClickHouseEmptyTableWriter.Instance);
                }
                catch (Exception ex)
                {
                    writer.Discard();
                    throw ClickHouseHandledException.Wrap(ex);
                }

                await WithCancellationToken(cancellationToken, ct => writer.Flush(async, ct));
            }

            public async ValueTask SendCancel(bool async)
            {
                CheckDisposed();

                var writer = _client._writer;
                writer.Write7BitInt32((int) ClientMessageCode.Cancel);

                await writer.Flush(async, CancellationToken.None);
            }

            public async ValueTask SendPing(bool async, CancellationToken cancellationToken)
            {
                CheckDisposed();

                var writer = _client._writer;
                writer.Write7BitInt32((int) ClientMessageCode.Ping);

                await WithCancellationToken(cancellationToken, ct => writer.Flush(async, ct));
            }

            public async ValueTask SendTable(IClickHouseTableWriter table, bool async, CancellationToken cancellationToken)
            {
                CheckDisposed();

                try
                {
                    WriteTable(table);
                }
                catch (Exception ex)
                {
                    _client._writer.Discard();
                    throw ClickHouseHandledException.Wrap(ex);
                }

                await WithCancellationToken(cancellationToken, ct => _client._writer.Flush(async, ct));
            }

            private void WriteTable(IClickHouseTableWriter table)
            {
                var writer = _client._writer;

                writer.Write7BitInt32((int) ClientMessageCode.Data);
                writer.WriteString(table.TableName);

                var compression = _client._settings.Compress ? CompressionAlgorithm.Lz4 : CompressionAlgorithm.None;
                writer.BeginCompress(compression, _client._settings.CompressionBlockSize);

                writer.WriteByte(BlockFieldCodes.IsOverflows);
                writer.WriteBool(false); // is overflow
                writer.WriteByte(BlockFieldCodes.BucketNum);
                writer.WriteInt32(-1); // data size in block. -1 for null

                if (_client.ServerInfo.Revision >= ClickHouseProtocolRevisions.MinRevisionWithOutOfOrderBucketsInAggregation)
                {
                    writer.WriteByte(BlockFieldCodes.OutOfOrderBuckets);
                    writer.Write7BitInt32(0); // There's no out-of-order buckets
                }

                writer.WriteByte(BlockFieldCodes.End);

                writer.Write7BitInt32(table.Columns.Count);
                writer.Write7BitInt32(table.RowCount);

                foreach (var column in table.Columns)
                {
                    writer.WriteString(column.ColumnName);
                    writer.WriteString(column.ColumnType);

                    if (_client.ServerInfo.Revision >= ClickHouseProtocolRevisions.MinRevisionWithCustomSerialization)
                        writer.WriteBool(false); // has_custom

                    if (table.RowCount == 0)
                        continue;

                    while (true)
                    {
                        var size = writer.WriteRaw(mem => column.WritePrefix(mem.Span));
                        if (size.Elements == 1)
                            break;

                        if (size.Elements != 0)
                            throw new ClickHouseException(ClickHouseErrorCodes.InternalError, $"Internal error. A column writer returned an unexpected number of prefixes: {size.Elements}.");
                    }

                    int rowCount = table.RowCount;
                    while (rowCount > 0)
                    {
                        var size = writer.WriteRaw(mem => column.WriteNext(mem.Span));
                        rowCount -= size.Elements;
                    }
                }

                writer.EndCompress();
            }

            public async ValueTask<IServerMessage> ReadMessage(bool async, CancellationToken cancellationToken)
            {
                return await WithCancellationToken(cancellationToken, ct => ReadMessageInternal(async, ct));
            }

            private async ValueTask<IServerMessage> ReadMessageInternal(bool async, CancellationToken cancellationToken)
            {
                IServerMessage message;
                do
                {
                    message = await _client._reader.ReadMessage(_client.ServerInfo.Revision, true, async, cancellationToken);
                } while (_client.TryInterceptMessage(message));

                return message;
            }

            public async ValueTask<string> ReadTableColumns(bool async, CancellationToken cancellationToken)
            {
                var compression = CompressionAlgorithm.None;
                if (ServerInfo.Revision >= ClickHouseProtocolRevisions.MinRevisionWithCompressedLogsProfileEventsColumns)
                    compression = _client._settings.Compress ? CompressionAlgorithm.Lz4 : CompressionAlgorithm.None;

                var reader = _client._reader;
                if (compression != CompressionAlgorithm.None)
                    reader.BeginDecompress(compression);

                await reader.ReadString(async, cancellationToken);
                var result = await reader.ReadString(async, cancellationToken);

                if (compression != CompressionAlgorithm.None)
                    reader.EndDecompress();

                return result;
            }

            public async ValueTask<ClickHouseTable> ReadTable(ServerDataMessage dataMessage, IReadOnlyList<ClickHouseReaderColumnSettings>? columnSettings, bool async, CancellationToken cancellationToken)
            {
                var withDecompression = true;
                if (dataMessage.MessageCode == ServerMessageCode.ProfileEvents)
                    withDecompression = ServerInfo.Revision >= ClickHouseProtocolRevisions.MinRevisionWithCompressedLogsProfileEventsColumns;

                var result = await WithCancellationToken(
                    cancellationToken,
                    ct =>
                        ReadTable(
                            withDecompression,
                            (typeInfo, rowCount, mode) => typeInfo.CreateColumnReader(rowCount, mode),
                            (columnInfo, reader, index) => ReadTableColumn(columnInfo, reader, columnSettings == null || columnSettings.Count <= index ? default : columnSettings[index]),
                            async,
                            ct)
                );

                Debug.Assert(result.columns != null);
                var blockHeader = new BlockHeader(dataMessage.TempTableName, result.columnInfos.AsReadOnly(), result.rowCount);
                return new ClickHouseTable(blockHeader, result.columns.AsReadOnly());
            }

            public async ValueTask<BlockHeader> SkipTable(ServerDataMessage dataMessage, bool async, CancellationToken cancellationToken)
            {
                bool withDecompression = true;
                if (dataMessage.MessageCode == ServerMessageCode.ProfileEvents)
                    withDecompression = ServerInfo.Revision >= ClickHouseProtocolRevisions.MinRevisionWithCompressedLogsProfileEventsColumns;

                var result = await WithCancellationToken(cancellationToken, ct => ReadTable(withDecompression, (typeInfo, rowCount, mode) => typeInfo.CreateSkippingColumnReader(rowCount, mode), null, async, ct));
                return new BlockHeader(dataMessage.TempTableName, result.columnInfos.AsReadOnly(), result.rowCount);
            }

            private async ValueTask<(List<ColumnInfo> columnInfos, List<IClickHouseTableColumn>? columns, int rowCount)> ReadTable<TReader>(
                bool withDecompression,
                Func<IClickHouseColumnTypeInfo, int, ClickHouseColumnSerializationMode, TReader> createColumnReader,
                Func<ColumnInfo, TReader, int, IClickHouseTableColumn>? readTableColumn,
                bool async,
                CancellationToken cancellationToken)
                where TReader : IClickHouseColumnReaderBase
            {
                CheckDisposed();

                var compression = withDecompression && _client._settings.Compress ? CompressionAlgorithm.Lz4 : CompressionAlgorithm.None;
                var reader = _client._reader;
                reader.BeginDecompress(compression);

                int blockFieldCode;
                bool isOverflows = false;
                // It seems that this value is used only for internal purposes and does not affect the format of the block
                int bucketNum = -1;
                do
                {
                    blockFieldCode = await reader.Read7BitInt32(async, cancellationToken);
                    switch (blockFieldCode)
                    {
                        case BlockFieldCodes.IsOverflows:
                            isOverflows = await reader.ReadBool(async, cancellationToken);
                            break;

                        case BlockFieldCodes.BucketNum:
                            bucketNum = await reader.ReadInt32(async, cancellationToken);
                            break;

                        case BlockFieldCodes.OutOfOrderBuckets:
                            var outOfOrderBucketsNum = await reader.Read7BitInt32(async, cancellationToken);
                            await reader.SkipBytes(outOfOrderBucketsNum * sizeof(int), async, cancellationToken);
                            break;

                        case BlockFieldCodes.End:
                            break;

                        default:
                            throw new ClickHouseException(ClickHouseErrorCodes.ProtocolUnexpectedResponse, $"Internal error. Unexpected block field code (0x{blockFieldCode:X}) received from the server.");
                    }
                } while (blockFieldCode != BlockFieldCodes.End);

                var columnCount = await reader.Read7BitInt32(async, cancellationToken);
                var rowCount = await reader.Read7BitInt32(async, cancellationToken);

                if (isOverflows)
                    throw new NotImplementedException("TODO: implement support for is_overflows.");

                var columnInfos = new List<ColumnInfo>(columnCount);
                var columns = readTableColumn == null ? null : new List<IClickHouseTableColumn>(columnCount);
                for (int i = 0; i < columnCount; i++)
                {
                    var columnName = await reader.ReadString(async, cancellationToken);
                    var columnTypeName = await reader.ReadString(async, cancellationToken);

                    var serializationMode = ClickHouseColumnSerializationMode.Default;
                    if (_client.ServerInfo.Revision >= ClickHouseProtocolRevisions.MinRevisionWithCustomSerialization)
                    {
                        var hasCustom = await reader.ReadBool(async, cancellationToken);
                        if (hasCustom)
                            serializationMode = ClickHouseColumnSerializationMode.Custom;
                    }

                    var columnType = _client._typeInfoProvider.GetTypeInfo(columnTypeName);
                    var columnInfo = new ColumnInfo(columnName, columnType);
                    columnInfos.Add(columnInfo);

                    var columnReader = createColumnReader(columnType, rowCount, serializationMode);
                    if (rowCount > 0)
                    {
                        while (true)
                        {
                            var sequenceSize = await reader.ReadRaw(columnReader.ReadPrefix, async, cancellationToken);
                            if (sequenceSize.Elements == 1)
                                break;

                            if (sequenceSize.Elements != 0)
                                throw new ClickHouseException(ClickHouseErrorCodes.InternalError, $"Internal error. Received an unexpected number of column prefixes: {sequenceSize.Elements}.");
                            if (sequenceSize.Bytes == 0)
                                throw new ClickHouseException(ClickHouseErrorCodes.InternalError, $"Internal error. A prefix reader for the column '{columnName}' of type '{columnTypeName}' consumed zero bytes from a non-empty sequence but didn't signal about completion.");
                        }
                    }

                    var columnRowCount = rowCount;
                    while (columnRowCount > 0)
                    {
                        var sequenceSize = await reader.ReadRaw(columnReader.ReadNext, async, cancellationToken);

                        if (sequenceSize.Elements < 0)
                            throw new InvalidOperationException("The number of elements must be greater than zero.");
                        if (sequenceSize.Elements > columnRowCount)
                            throw new InvalidOperationException($"The number of rows in the column \"{columnName}\" is greater than the number of rows in the table.");
                        if (sequenceSize.Elements < columnRowCount)
                            await reader.Advance(async, cancellationToken);

                        columnRowCount -= sequenceSize.Elements;
                    }

                    if (columns != null)
                    {
                        Debug.Assert(readTableColumn != null);
                        var column = readTableColumn(columnInfo, columnReader, i);
                        columns.Add(column);
                    }
                }

                reader.EndDecompress();
                return (columnInfos, columns, rowCount);                
            }

            private static IClickHouseTableColumn ReadTableColumn(ColumnInfo columnInfo, IClickHouseColumnReader columnReader, ClickHouseReaderColumnSettings settings)
            {
                var column = columnReader.EndRead(settings.Column);

                var reinterpreter = settings.Reinterpreter;
                if (reinterpreter != null)
                {
                    var reinterpretedColumn = reinterpreter.TryReinterpret(column);
                    if (reinterpretedColumn != null)
                        return reinterpretedColumn;

                    return new ReinterpretedTableColumn(column, CreateCastFunc(columnInfo, reinterpreter.BuiltInConvertToType, reinterpreter.ExternalConvertToType));
                }

                return column;
            }

            private static Func<object, object> CreateCastFunc(ColumnInfo columnInfo, Type? builtInConvertToType, Type? externalConvertToType)
            {
                if ((externalConvertToType ?? builtInConvertToType) == typeof(object))
                    return value => value; // This is fine, everything is an object

                return CastFailed;

                object CastFailed(object value)
                {
                    if (value == DBNull.Value)
                        return value;

                    if (builtInConvertToType != null)
                    {
                        if (externalConvertToType == null)
                        {
                            throw new ClickHouseException(
                                ClickHouseErrorCodes.ColumnTypeMismatch,
                                $"A value from the column \"{columnInfo.Name}\" of type \"{columnInfo.TypeInfo.GetFieldType()}\" can't be converted to type \"{builtInConvertToType}\". "
                                + "This type is defined in the column settings.");
                        }

                        throw new ClickHouseException(
                            ClickHouseErrorCodes.ColumnTypeMismatch,
                            $"A value from the column \"{columnInfo.Name}\" of type \"{columnInfo.TypeInfo.GetFieldType()}\" can't be converted to type \"{builtInConvertToType}\". "
                            + $"This type is implicitly defined by the callback function for a value conversion. The callback function returns a value of type \"{externalConvertToType}\".");
                    }

                    throw new ClickHouseException(
                        ClickHouseErrorCodes.InternalError,
                        $"ClickHouseClient didn't find a suitable type conversion for the column \"{columnInfo.Name}\" of type \"{columnInfo.TypeInfo.GetFieldType()}\". "
                        + "This is an internal error. Please, report a bug if you see this message.");
                }
            }

            private async ValueTask<T> WithCancellationToken<T>(CancellationToken token, Func<CancellationToken, ValueTask<T>> execute)
            {
                if (!_sessionCancellationToken.CanBeCanceled)
                    return await execute(token);

                using var linkedTs = token.CanBeCanceled ? CancellationTokenSource.CreateLinkedTokenSource(token, _sessionCancellationToken) : null;
                var effectiveToken = linkedTs?.Token ?? _sessionCancellationToken;
                try
                {
                    return await execute(effectiveToken);
                }
                catch (OperationCanceledException ex) when (ex.CancellationToken == effectiveToken && effectiveToken.IsCancellationRequested)
                {
                    throw CreateCancellationException(ex, token);
                }
            }

            private async ValueTask WithCancellationToken(CancellationToken token, Func<CancellationToken, ValueTask> execute)
            {
                if (!_sessionCancellationToken.CanBeCanceled)
                {
                    await execute(token);
                    return;
                }

                using var linkedTs = token.CanBeCanceled ? CancellationTokenSource.CreateLinkedTokenSource(token, _sessionCancellationToken) : null;
                var effectiveToken = linkedTs?.Token ?? _sessionCancellationToken;
                try
                {
                    await execute(effectiveToken);
                }
                catch (OperationCanceledException ex) when (ex.CancellationToken == effectiveToken && effectiveToken.IsCancellationRequested)
                {
                    throw CreateCancellationException(ex, token);
                }
            }

            private Exception CreateCancellationException(OperationCanceledException ex, CancellationToken token)
            {
                // Prefer the caller's token even if the command timeout has also expired. (#124)
                if (token.IsCancellationRequested)
                {
                    if (ex is TaskCanceledException)
                        return new TaskCanceledException(ex.Message, ex, token);

                    return new OperationCanceledException(ex.Message, ex, token);
                }

                Debug.Assert(_sessionCancellationToken.IsCancellationRequested);
                return new ClickHouseException(ClickHouseErrorCodes.CommandTimeout,
                    FormattableString.Invariant($"The command timeout ({_commandTimeout.TotalSeconds} s) expired."), ex);
            }

            private void CheckDisposed()
            {
                if (IsDisposed)
                    throw new ObjectDisposedException("Internal error. This object was disposed and no more has an exclusive access to the network stream.");

                if (_client.State == ClickHouseTcpClientState.Failed)
                {
                    if (_client._unhandledException != null)
                        throw new ClickHouseException(ClickHouseErrorCodes.InvalidConnectionState, "Connection is broken.", _client._unhandledException);

                    throw new ClickHouseException(ClickHouseErrorCodes.InvalidConnectionState, "Connection is broken.");
                }                
            }

            public async ValueTask<Exception?> SetFailed(Exception? unhandledException, bool sendCancel, bool async)
            {
                if (IsDisposed)
                    return null;

                Exception? networkException = null;
                if (sendCancel)
                {
                    try
                    {
                        await SendCancel(async);
                    }
                    catch (Exception ex)
                    {
                        networkException = new ClickHouseException(ClickHouseErrorCodes.NetworkError, "Network error. Operation was not canceled properly.", ex);                        
                    }
                }

                _client.SetFailed(unhandledException);

                Exception? externalException = null;
                if (_externalResources != null)
                {
                    externalException = await _externalResources.ReleaseOnFailure(unhandledException, async);

                    if (ReferenceEquals(unhandledException, externalException))
                        externalException = null;
                }

                var exceptions = new List<Exception>(3);
                if (unhandledException != null)
                    exceptions.Add(unhandledException);

                if (networkException != null)
                    exceptions.Add(networkException);

                if (externalException != null)
                    exceptions.Add(externalException);

                switch (exceptions.Count)
                {
                    case 0:
                        return null;
                    case 1:
                        return exceptions[0];
                    default:
                        return new AggregateException(exceptions);
                }
            }

            public void Dispose()
            {
                TaskHelper.WaitNonAsyncTask(Dispose(false));
            }

            public ValueTask DisposeAsync()
            {
                return Dispose(true);
            }

            public ValueTask Dispose(bool async)
            {
                if (IsDisposed || IsFailed)
                    return default;

                Interlocked.CompareExchange(ref _client._state, (int)ClickHouseTcpClientState.Ready, (int)ClickHouseTcpClientState.Active);
                _client._syncSessionOwnerThreadId = 0;
                _client._semaphore.Release();
                IsDisposed = true;

                return _externalResources?.Release(async) ?? default;
            }
        }
    }
}

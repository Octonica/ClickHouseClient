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

using Octonica.ClickHouseClient.Exceptions;
using Octonica.ClickHouseClient.Protocol;
using Octonica.ClickHouseClient.Utils;
using System;
using System.Buffers;

namespace Octonica.ClickHouseClient.Types
{
    internal sealed class ReplicatedSerializationColumnReader : IClickHouseColumnReader
    {
        private readonly IClickHouseColumnTypeInfo _columnType;
        private readonly int _rowCount;
        private readonly bool _readElementPrefix;
        private readonly LowCardinalityTableColumnNullableMode _nullableMode;

        private IClickHouseColumnReaderBase? _prefixReader;
        private byte[]? _prefix;
        private bool _prefixRead;

        private byte[]? _indices;
        private int _keySize;
        private int _indicesOffset;

        private IClickHouseColumnReader? _baseReader;
        private int _baseRowCount;
        private int _baseOffset;

        public ReplicatedSerializationColumnReader(IClickHouseColumnTypeInfo columnType, int rowCount, LowCardinalityTableColumnNullableMode nullableMode,
            bool readElementPrefix = false)
        {
            _columnType = columnType;
            _rowCount = rowCount;
            _nullableMode = nullableMode;
            _readElementPrefix = readElementPrefix;
        }

        public SequenceSize ReadNext(ReadOnlySequence<byte> sequence)
        {
            // An array's element prefix precedes the indexes and the number of base rows. (#123)
            if (_readElementPrefix && !_prefixRead)
            {
                _prefixReader ??= _columnType.CreateSkippingColumnReader(0);
                var prefix = _prefixReader.ReadPrefix(sequence);
                if (prefix.Bytes > 0)
                {
                    var offset = _prefix?.Length ?? 0;
                    Array.Resize(ref _prefix, checked(offset + prefix.Bytes));
                    sequence.Slice(0, prefix.Bytes).CopyTo(_prefix.AsSpan(offset));
                }

                if (prefix.Elements == 0)
                    return prefix;

                if (prefix.Elements != 1)
                    throw new ClickHouseException(ClickHouseErrorCodes.InternalError, $"Internal error. Received an unexpected number of column prefixes: {prefix.Elements}.");

                _prefixRead = true;
                _prefixReader = null;
                return ReadNext(sequence.Slice(prefix.Bytes)).AddBytes(prefix.Bytes);
            }

            if (_baseReader != null)
            {
                var result = _baseReader.ReadNext(sequence);
                if (_baseOffset + result.Elements == _baseRowCount)
                    result = new SequenceSize(result.Bytes, _rowCount - _baseOffset);

                _baseOffset += result.Elements;
                return result;
            }

            int totalBytes = 0;
            var seq = sequence;
            int bytesRead;
            if (_indices == null)
            {
                if (!ClickHouseBinaryProtocolReader.TryRead7BitInteger(seq, out var indexRowCount, out bytesRead))
                    return SequenceSize.Empty;

                if (checked((int)indexRowCount) != _rowCount)
                    throw new ClickHouseException(ClickHouseErrorCodes.ProtocolUnexpectedResponse, $"Unexpected number of index elements ({indexRowCount}) when reading a column with 'replicated' serialization. This number doesn't much expected row count ({_rowCount}).");

                totalBytes += bytesRead;
                seq = sequence.Slice(totalBytes);
                if (seq.IsEmpty)
                    return SequenceSize.Empty;

                _keySize = seq.FirstSpan[0];
                switch (_keySize)
                {
                    case 1:
                    case 2:
                    case 4:
                    case 8:
                        break;

                    default:
                        throw new ClickHouseException(ClickHouseErrorCodes.ProtocolUnexpectedResponse, $"Unexpected key ({_keySize}) size when reading a column with 'replicated' serialization.");
                }

                ++totalBytes;
                _indices = new byte[checked(_keySize * _rowCount)];
            }

            seq = sequence.Slice(totalBytes);
            var len = Math.Min(_indices.Length - _indicesOffset, checked((int)seq.Length));

            seq.Slice(0, len).CopyTo(_indices.AsSpan().Slice(_indicesOffset, len));
            _indicesOffset += len;
            totalBytes += len;

            if (_indicesOffset < _indices.Length)
                return new SequenceSize(totalBytes, 0);

            seq = sequence.Slice(totalBytes);
            if (!ClickHouseBinaryProtocolReader.TryRead7BitInteger(seq, out var realRowCount, out bytesRead))
                return new SequenceSize(totalBytes, 0);

            totalBytes += bytesRead;
            seq = sequence.Slice(totalBytes);

            _baseRowCount = checked((int)realRowCount);
            _baseReader = _columnType.CreateColumnReader(_baseRowCount);
            FeedPrefix(_baseReader);
            var baseResult = ReadNext(seq);
            return baseResult.AddBytes(totalBytes);
        }

        private void FeedPrefix(IClickHouseColumnReaderBase reader)
        {
            if (_prefix == null || _prefix.Length == 0)
                return;

            var prefixSize = reader.ReadPrefix(new ReadOnlySequence<byte>(_prefix));
            if (prefixSize.Bytes == 0 && prefixSize.Elements == 0)
                throw new ClickHouseException(ClickHouseErrorCodes.InternalError, "Internal error. Failed to read the column prefix.");

            if (prefixSize.Bytes != _prefix.Length)
                throw new ClickHouseException(ClickHouseErrorCodes.InternalError, $"Internal error. The column prefix' size is {_prefix.Length}, but the number of consumed bytes is {prefixSize.Bytes}.");

            if (prefixSize.Elements != 1)
                throw new ClickHouseException(ClickHouseErrorCodes.InternalError, $"Internal error. Received an unexpected number of column prefixes: {prefixSize.Elements}.");
        }

        public IClickHouseTableColumn EndRead(ClickHouseColumnSettings? settings)
        {
            if (_baseReader == null)
            {
                var emptyBaseReader = _columnType.CreateColumnReader(0);
                return emptyBaseReader.EndRead(settings);
            }

            var baseColumn = _baseReader.EndRead(settings);
            return new LowCardinalityTableColumn(new ReadOnlyMemory<byte>(_indices), _keySize, baseColumn, _nullableMode);
        }
    }
}

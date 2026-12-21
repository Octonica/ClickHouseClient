#region License Apache 2.0
/* Copyright 2021, 2024, 2026 Octonica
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
using System.Diagnostics.CodeAnalysis;

namespace Octonica.ClickHouseClient.Types
{
    internal sealed class Date32TableColumn : IClickHouseTableColumn<DateOnly>
    {
        private readonly ReadOnlyMemory<int> _buffer;

        private static readonly DateOnly UnixEpoch = DateOnly.FromDateTime(DateTime.UnixEpoch);

        public int RowCount => _buffer.Length;

        // The default sparse value '1970-01-01' is not equal to the default column value '1901-01-01'.
        // Here we should return the value corresponding to 0, which is 1970-01-01.
        public DateOnly DefaultValue => UnixEpoch;

        public Date32TableColumn(ReadOnlyMemory<int> buffer)
        {
            _buffer = buffer;
        }

        public bool IsNull(int index)
        {
            return false;
        }

        object IClickHouseTableColumn.GetValue(int index)
        {
            return GetValue(index);
        }

        public DateOnly GetValue(int index)
        {
            var value = _buffer.Span[index];
            return UnixEpoch.AddDays(value);
        }

        public IClickHouseTableColumn<T>? TryReinterpret<T>()
        {
            if (typeof(T) == typeof(DateTime))
                return (IClickHouseTableColumn<T>)(object)new ReinterpretedTableColumn<DateOnly, DateTime>(this, dateOnly => dateOnly.ToDateTime(TimeOnly.MinValue));

            if (typeof(T) == typeof(DateTime?))
                return (IClickHouseTableColumn<T>)(object)new NullableStructTableColumn<DateTime>(null, new ReinterpretedTableColumn<DateOnly, DateTime>(this, dateOnly => dateOnly.ToDateTime(TimeOnly.MinValue)));

            if (typeof(T) == typeof(DateOnly?))
                return (IClickHouseTableColumn<T>)(object)new NullableStructTableColumn<DateOnly>(null, this);

            return null;
        }

        public bool TryDipatch<T>(IClickHouseTableColumnDispatcher<T> dispatcher, [MaybeNullWhen(false)] out T dispatchedValue)
        {
            dispatchedValue = dispatcher.Dispatch(this);
            return true;
        }
    }
}

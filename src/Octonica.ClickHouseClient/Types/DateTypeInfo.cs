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

using Octonica.ClickHouseClient.Exceptions;
using Octonica.ClickHouseClient.Protocol;
using Octonica.ClickHouseClient.Utils;
using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;

namespace Octonica.ClickHouseClient.Types
{
    internal sealed class DateTypeInfo : SimpleTypeInfo
    {
        public const string FormatStr = "yyyy-MM-dd";

        private const string DefaultValueStr = "1970-01-01";

        private static readonly DateOnly UnixEpoch = DateOnly.FromDateTime(DateTime.UnixEpoch);

        private static readonly DateTime MaxDateTimeValue = DateTime.UnixEpoch.AddDays(ushort.MaxValue);

        private static readonly DateOnly MaxDateOnlyValue = UnixEpoch.AddDays(ushort.MaxValue);

        public DateTypeInfo()
            : base("Date")
        {
        }

        public override IClickHouseColumnReader CreateColumnReader(int rowCount)
        {
            return new DateReader(rowCount);
        }

        public override IClickHouseColumnReaderBase CreateSkippingColumnReader(int rowCount)
        {
            return new SimpleSkippingColumnReader(sizeof(ushort), rowCount);
        }

        public override ClickHouseDbType GetDbType()
        {
            return ClickHouseDbType.Date;
        }

        public override IClickHouseColumnWriter CreateColumnWriter<T>(string columnName, IReadOnlyList<T> rows, ClickHouseColumnSettings? columnSettings)
        {
            IReadOnlyList<DateOnly> dateOnlyRows;
            if (typeof(T) == typeof(DateOnly))
                dateOnlyRows = (IReadOnlyList<DateOnly>)rows;
            else if (typeof(T) == typeof(DateTime))
                dateOnlyRows = ((IReadOnlyList<DateTime>)rows).Map(DateOnly.FromDateTime);
            else
                throw new ClickHouseException(ClickHouseErrorCodes.TypeNotSupported, $"The type \"{typeof(T)}\" can't be converted to the ClickHouse type \"{ComplexTypeName}\".");

            return new DateWriter(columnName, ComplexTypeName, dateOnlyRows);
        }

        public override IClickHouseParameterWriter<T> CreateParameterWriter<T>()
        {
            var type = typeof(T);
            if (type == typeof(DBNull))
                throw new ClickHouseException(ClickHouseErrorCodes.TypeNotSupported, $"The ClickHouse type \"{ComplexTypeName}\" does not allow null values.");

            object writer = default(T) switch
            {
                DateOnly => new DateOnlyParameterWriter(this),
                DateTime => new DateTimeParameterWriter(this),
                _ => throw new ClickHouseException(ClickHouseErrorCodes.TypeNotSupported, $"The type \"{type}\" can't be converted to the ClickHouse type \"{ComplexTypeName}\".")
            };

            return (IClickHouseParameterWriter<T>)writer;
        }

        public override Type GetFieldType()
        {
            return typeof(DateOnly);
        }

        private static ushort DateOnlyToDays(DateOnly value)
        {
            if (value == default)
                return 0;

            var days = value.DayNumber - UnixEpoch.DayNumber;
            if (days < 0 || days > ushort.MaxValue)
                throw new OverflowException("The value must be in range [1970-01-01, 2149-06-06].");

            return (ushort)days;
        }

        private sealed class DateReader : StructureReaderBase<DateOnly>
        {
            public DateReader(int rowCount)
                : base(sizeof(ushort), rowCount)
            {
            }

            protected override DateOnly ReadElement(ReadOnlySpan<byte> source)
            {
                var value = BitConverter.ToUInt16(source);
                if (value == 0)
                    return default;

                return UnixEpoch.AddDays(value);
            }

            protected override IClickHouseTableColumn<DateOnly> EndRead(ClickHouseColumnSettings? settings, ReadOnlyMemory<DateOnly> buffer)
            {
                return new DateOnlyTableColumn(buffer);
            }
        }

        private sealed class DateWriter : StructureWriterBase<DateOnly, ushort>
        {
            public DateWriter(string columnName, string columnType, IReadOnlyList<DateOnly> rows)
                : base(columnName, columnType, sizeof(ushort), rows)
            {
            }

            protected override ushort Convert(DateOnly value)
            {
                return DateOnlyToDays(value);
            }
        }

        private sealed class DateOnlyParameterWriter : IClickHouseParameterWriter<DateOnly>
        {
            private readonly DateTypeInfo _typeInfo;

            public DateOnlyParameterWriter(DateTypeInfo typeInfo)
            {
                _typeInfo = typeInfo;
            }

            public bool TryCreateParameterValueWriter(DateOnly value, bool isNested, [NotNullWhen(true)] out IClickHouseParameterValueWriter? valueWriter)
            {
                var strVal = ValueToString(value);
                if (isNested)
                    strVal = $"'{strVal}'";

                valueWriter = new SimpleLiteralValueWriter(strVal.AsMemory());
                return true;
            }

            public StringBuilder Interpolate(StringBuilder queryBuilder, DateOnly value)
            {
                var strVal = ValueToString(value);
                return queryBuilder.Append('\'').Append(strVal).Append("'::").Append(_typeInfo.ComplexTypeName);
            }

            public StringBuilder Interpolate(StringBuilder queryBuilder, IClickHouseTypeInfoProvider typeInfoProvider, Func<StringBuilder, IClickHouseColumnTypeInfo, Func<StringBuilder, Func<StringBuilder, StringBuilder>, StringBuilder>, StringBuilder> writeValue)
            {
                return writeValue(queryBuilder, _typeInfo, FunctionHelper.Apply);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private static string ValueToString(DateOnly value)
            {
                if (value == default)
                    return DefaultValueStr;

                if (value < UnixEpoch || value > MaxDateOnlyValue)
                    throw new OverflowException($"The value must be in range [{DateTime.UnixEpoch}, {MaxDateOnlyValue}].");

                return value.ToString(FormatStr, CultureInfo.InvariantCulture);
            }
        }

        private sealed class DateTimeParameterWriter : IClickHouseParameterWriter<DateTime>
        {
            private readonly DateTypeInfo _typeInfo;

            public DateTimeParameterWriter(DateTypeInfo typeInfo)
            {
                _typeInfo = typeInfo;
            }

            public bool TryCreateParameterValueWriter(DateTime value, bool isNested, [NotNullWhen(true)] out IClickHouseParameterValueWriter? valueWriter)
            {
                var strVal = ValueToString(value);
                if (isNested)
                    strVal = $"'{strVal}'";

                valueWriter = new SimpleLiteralValueWriter(strVal.AsMemory());
                return true;
            }

            public StringBuilder Interpolate(StringBuilder queryBuilder, DateTime value)
            {
                var strVal = ValueToString(value);
                return queryBuilder.Append('\'').Append(strVal).Append("'::").Append(_typeInfo.ComplexTypeName);
            }

            public StringBuilder Interpolate(StringBuilder queryBuilder, IClickHouseTypeInfoProvider typeInfoProvider, Func<StringBuilder, IClickHouseColumnTypeInfo, Func<StringBuilder, Func<StringBuilder, StringBuilder>, StringBuilder>, StringBuilder> writeValue)
            {
                return writeValue(queryBuilder, _typeInfo, FunctionHelper.Apply);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private static string ValueToString(DateTime value)
            {
                if (value == default)
                    return DefaultValueStr;

                if (value < DateTime.UnixEpoch || value > MaxDateTimeValue)
                    throw new OverflowException($"The value must be in range [{DateTime.UnixEpoch}, {MaxDateTimeValue}].");

                return value.ToString(FormatStr, CultureInfo.InvariantCulture);
            }
        }
    }
}

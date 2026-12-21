#region License Apache 2.0
/* Copyright 2021, 2023-2024, 2026 Octonica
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
    internal sealed class Date32TypeInfo : SimpleTypeInfo
    {
        public const int MinValue = -25567;
        public const int MaxValue = 120529;

        private const string FormatStr = DateTypeInfo.FormatStr;
        private const string DefaultValueStr = "1900-01-01";

        private static readonly DateTime MinDateTimeValue = DateTime.UnixEpoch.AddDays(MinValue);
        private static readonly DateTime MaxDateTimeValue = DateTime.UnixEpoch.AddDays(MaxValue + 1).Subtract(TimeSpan.FromTicks(1));

        private static readonly DateOnly UnixEpoch = DateOnly.FromDateTime(DateTime.UnixEpoch);

        private static readonly DateOnly MinDateOnlyValue = UnixEpoch.AddDays(MinValue);
        private static readonly DateOnly MaxDateOnlyValue = UnixEpoch.AddDays(MaxValue);

        public Date32TypeInfo()
            :base("Date32")
        {
        }

        public override IClickHouseColumnReader CreateColumnReader(int rowCount)
        {
            return new Date32Reader(rowCount);
        }

        public override IClickHouseColumnReaderBase CreateSkippingColumnReader(int rowCount)
        {
            return new SimpleSkippingColumnReader(sizeof(uint), rowCount);
        }

        public override ClickHouseDbType GetDbType()
        {
            return ClickHouseDbType.Date32;
        }

        public override Type GetFieldType()
        {
            return typeof(DateOnly);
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

            return new Date32Writer(columnName, ComplexTypeName, dateOnlyRows);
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

        private static int DateOnlyToDays(DateOnly value)
        {
            if (value == default)
                return MinValue;

            var days = value.DayNumber - UnixEpoch.DayNumber;
            if (days < MinValue || days > MaxValue)
                throw new OverflowException("The value must be in range [1925-01-01, 2283-11-11].");

            return days;
        }

        private sealed class Date32Reader : StructureReaderBase<int, DateOnly>
        {
            protected override bool BitwiseCopyAllowed => true;

            public Date32Reader(int rowCount) 
                : base(sizeof(int), rowCount)
            {
            }

            protected override int ReadElement(ReadOnlySpan<byte> source)
            {
                return BitConverter.ToInt32(source);
            }

            protected override IClickHouseTableColumn<DateOnly> EndRead(ClickHouseColumnSettings? settings, ReadOnlyMemory<int> buffer)
            {
                return new Date32TableColumn(buffer);
            }
        }

        private sealed class Date32Writer : StructureWriterBase<DateOnly, int>
        {
            public Date32Writer(string columnName, string columnType, IReadOnlyList<DateOnly> rows)
                : base(columnName, columnType, sizeof(int), rows)
            {
            }

            protected override int Convert(DateOnly value)
            {
                return DateOnlyToDays(value);
            }
        }

        private sealed class DateOnlyParameterWriter : IClickHouseParameterWriter<DateOnly>
        {
            private readonly Date32TypeInfo _typeInfo;

            public DateOnlyParameterWriter(Date32TypeInfo typeInfo)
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

                if (value < MinDateOnlyValue || value > MaxDateOnlyValue)
                    throw new OverflowException($"The value must be in range [{MinDateOnlyValue}, {MaxDateOnlyValue}].");

                return value.ToString(FormatStr, CultureInfo.InvariantCulture);
            }
        }

        private sealed class DateTimeParameterWriter : IClickHouseParameterWriter<DateTime>
        {
            private readonly Date32TypeInfo _typeInfo;

            public DateTimeParameterWriter(Date32TypeInfo typeInfo)
            {
                _typeInfo = typeInfo;
            }

            public bool TryCreateParameterValueWriter(DateTime value, bool isNested, [NotNullWhen(true)] out IClickHouseParameterValueWriter? valueWriter)
            {
                var strVal = ValueToString(value);
                valueWriter = new SimpleLiteralValueWriter(strVal.AsMemory());
                return true;
            }

            public StringBuilder Interpolate(StringBuilder queryBuilder, DateTime value)
            {
                var strVal = ValueToString(value);
                return queryBuilder.Append('\'').Append(strVal).Append("\'::").Append(_typeInfo.ComplexTypeName);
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

                if (value < MinDateTimeValue || value > MaxDateTimeValue)
                    throw new OverflowException($"The value must be in range [{MinDateTimeValue}, {MaxDateTimeValue}].");

                return value.ToString(FormatStr, CultureInfo.InvariantCulture);
            }
        }
    }
}

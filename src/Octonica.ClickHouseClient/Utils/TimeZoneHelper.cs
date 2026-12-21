#region License Apache 2.0
/* Copyright 2021-2022, 2026 Octonica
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

namespace Octonica.ClickHouseClient.Utils
{
    internal static class TimeZoneHelper
    {
        public static TimeZoneInfo GetTimeZoneInfo(string timeZone)
        {
            return TimeZoneInfo.FindSystemTimeZoneById(timeZone);
        }

        public static string GetTimeZoneId(TimeZoneInfo timeZone)
        {
            if (timeZone.HasIanaId)
            {
                return timeZone.Id;
            }

            if (!TimeZoneInfo.TryConvertWindowsIdToIanaId(timeZone.Id, out var timeZoneCode))
            {
                throw new TimeZoneNotFoundException($"The IANA time zone identifier for the time zone '{timeZone.Id}' was not found.");
            }

            return timeZoneCode;
        }
    }
}

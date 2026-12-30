### Octonica.ClickHouseClient v4.2.1, 2026-12-30

#### New Feature

* Added support for .NET 11.
* Added support for ZSTD compression. The client detects the algorithm of the server's response (LZ4 or ZSTD) automatically,
  so it can read from ClickHouse 26.9 and later, where ZSTD is the default value of `network_compression_method`.
  On .NET 11 and later the client uses the built-in ZSTD codec. On .NET 8 and .NET 10 it uses `ZstdSharp.Port`
  ([#114](https://github.com/Octonica/ClickHouseClient/issues/114)).
* Added the connection setting `CompressionAlgorithm` (`ClickHouseCompressionAlgorithm`: `None`, `Lz4` or `Zstd`; the default value is `Lz4`).
  It defines the algorithm for the data sent by the client. `None` disables compression in both directions
  ([#114](https://github.com/Octonica/ClickHouseClient/issues/114)).
* Added the connection setting `CompressionLevel`. It is the compression level for the data sent by the client.
  When the value is not specified, the client uses the default level of the selected algorithm.

#### Backward Incompatible Change

* End of support for .NET 6.
* When `CommandTimeout` expires, the client now throws a `ClickHouseException` with the error code `ClickHouseErrorCodes.CommandTimeout`.
  Previously this case threw `OperationCanceledException`. Applications that handle command timeout as cancellation should update their error handling
  ([#124](https://github.com/Octonica/ClickHouseClient/issues/124)).

#### Bug Fix

* Parameters inside `//`, `# `, `#!`, and nested `/* */` comments are no longer substituted.
  Previously only `--` and non-nested `/* */` comments were skipped, so a placeholder in those other
  comment forms could be rewritten or rejected as a missing parameter.
* Parameters inside Unicode-quoted strings (`‘...’`) and identifiers (`“...”`) are no longer substituted.
* Parameters inside ClickHouse heredoc strings (`$tag$...$tag$`) are no longer substituted.
* When `CommandTimeout` expires, the client throws a `ClickHouseException` with the error code `ClickHouseErrorCodes.CommandTimeout`.
  If the caller's cancellation token is also cancelled, the client still throws an `OperationCanceledException` with the caller's token
  ([#124](https://github.com/Octonica/ClickHouseClient/issues/124)).
* Arrays repeated by `ARRAY JOIN` can now be read and skipped with lazy column replication enabled,
  including arrays with nullable elements and nested serialization prefixes
  ([#123](https://github.com/Octonica/ClickHouseClient/issues/123)).

#### Improvement

* The client throws a `ClickHouseException` with the error code `ClickHouseErrorCodes.CompressionDecoderError` when a compressed block is corrupted.
  Previously an error of decompression could be ignored
  ([#114](https://github.com/Octonica/ClickHouseClient/issues/114)).

#### Miscellaneous

* The connection setting `Compress` is obsolete, use `CompressionAlgorithm` instead. `Compress=false` still disables compression,
  unless `CompressionAlgorithm` is explicitly defined. The properties `Compress` and the constant `DefaultCompress` are marked with `ObsoleteAttribute`,
  so projects that treat warnings as errors should switch to `CompressionAlgorithm` and `DefaultCompressionAlgorithm`
  ([#114](https://github.com/Octonica/ClickHouseClient/issues/114)).
* Updated the runtime dependency `K4os.Compression.LZ4` from 1.3.8 to 1.3.10.
* Added the runtime dependency `ZstdSharp.Port` 0.9.1 for .NET 8 and .NET 10.

### Octonica.ClickHouseClient v4.1.10, 2026-12-08

#### Bug Fix

* Fixed a timeout in `Open` and `OpenAsync` when connecting to ClickHouse servers with native protocol revisions 54453 through 54470
  ([#111](https://github.com/Octonica/ClickHouseClient/issues/111)).

### Octonica.ClickHouseClient v4.1.8, 2026-11-24

#### Bug Fix

* `ClickHouseConnection.Open` and `OpenAsync` can reopen a connection in the `Broken` state when the previous TCP channel was closed. A client-side failure, such as reading an unsupported column type, no longer forces the caller to create a new connection object. The reopened connection is a new session
  ([#113](https://github.com/Octonica/ClickHouseClient/issues/113)).

#### Improvement

* Bulk insert with compression (`Compress=true`, the default) no longer slows down quadratically with the size of a block.
  The time spent on buffering a block before compression is now proportional to the size of the block
  ([#115](https://github.com/Octonica/ClickHouseClient/issues/115)).
* The client compresses data with the default LZ4 level instead of LZ4 HC (`L10_OPT`). The server uses the same level for
  the network compression. Bulk insert with compression (`Compress=true`, the default) is no longer limited by the speed
  of compression; the compressed traffic is slightly larger
  ([#116](https://github.com/Octonica/ClickHouseClient/issues/116)).
* The client compresses data in blocks of 1 MiB instead of 8 KiB, matching the default `max_compress_block_size` of the server.
  This makes bulk insert with compression faster and its traffic smaller. A connection allocates about 2 MiB
  for compression buffers when it sends compressed data for the first time
  ([#117](https://github.com/Octonica/ClickHouseClient/issues/117)).

### Octonica.ClickHouseClient v4.1.6, 2026-09-16

#### Backward Incompatible Change

* `ExecuteScalar` and `ExecuteScalarAsync` now return `null` when the result set is empty, matching `DbCommand`.
  A SQL `NULL` is still returned as `DBNull.Value`. Previously both cases returned `DBNull.Value`
  ([#94](https://github.com/Octonica/ClickHouseClient/issues/94)).
* Generic `ExecuteScalar<T>` and `ExecuteScalarAsync<T>` throw `ClickHouseException` with the error code `EmptyResult`
  when the result set is empty. Previously this case threw `InvalidCastException`.

#### New Feature

* Add property `ClickHouseCommand.Settings` (`ClickHouseQuerySettingCollection`) for per-query ClickHouse
  settings sent in the native protocol. Each `ClickHouseQuerySetting` keeps the original value, a wire-formatted
  string, and `Important`/`Custom` flags. `ClickHouseCommand.Extremes` now maps to the `extremes` setting in
  that collection.

* Add property `ClickHouseCommand.Activity`. It allows to pass an OpenTelemetry activity (`System.Diagnostics.Activity`)
 with queries executed by the command. The client sends the activity's trace id, span id, W3C trace state and flags in the query
 so the server can attach the query to the same distributed trace.
 Overloads of `ClickHouseConnection.CreateColumnWriter` and `CreateColumnWriterAsync` accept the same activity for bulk INSERT.

* Add connection setting `BusyConnectionMode` (`ClickHouseBusyConnectionMode`, default `Wait`). With `Throw`,
  a command on a connection that already has an active session throws `ClickHouseException` with the error code
  `OperationInProgress` instead of waiting for the session to be released
  ([#59](https://github.com/Octonica/ClickHouseClient/issues/59)).

#### Bug Fix

* A second **synchronous** command on the same thread no longer hangs while a data reader or column writer is
  open on the connection; it throws `ClickHouseException` with the error code `OperationInProgress`
  ([#59](https://github.com/Octonica/ClickHouseClient/issues/59)).
* `ExecuteNonQuery` and `ExecuteNonQueryAsync` no longer break the connection when the server returns an error.
  The next command on the same connection failed with "The connection is closed."; the connection and its session
  state are now preserved, matching `ExecuteReader` and `ExecuteScalar`
  ([#58](https://github.com/Octonica/ClickHouseClient/issues/58)).
* Fixed an error when reading the result of a two-level aggregation: "ClickHouseClient received N out-of-order bucket(s) in the server reply."
 Servers since v25.9 may produce aggregation buckets out of order ([#112](https://github.com/Octonica/ClickHouseClient/issues/112)).
* Fixed an error when reading a column with the `Replicated` serialization mode whose indexes are serialized as `UInt64` values:
 "Unexpected key (8) size when reading a column with 'replicated' serialization." ([#112](https://github.com/Octonica/ClickHouseClient/issues/112)).

### Octonica.ClickHouseClient v4.1.4, 2026-05-29

#### Bug Fix

* Fixed reading of prefixes for columns of types `LowCardinality` and `Tuple`.
 This error occurred only when connecting to a server with no compression (`Compress=false` in the connection string).
* Fixed error: "Expected one of serialization modes: sparse or default. Received value: 4."

#### Improvement

* Implemented reading of columns with the custom serialization mode `Replicated`.

### Octonica.ClickHouseClient v4.1.3, 2026-05-22

#### Backward Incompatible Change

* End of support for .NET Core 3.1.

#### New Feature

* Added support for .NET 10.

#### Bug Fix

* Fixed overly eager parameter-name validation that prevented sending queries containing unresolved parameters (for example, creating a parameterized view).
 The problem occurred when using a statement like:
 `CREATE VIEW view AS SELECT * FROM TABLE WHERE Column1={column1:datatype1} and Column2={column2:datatype2} ...`

### Octonica.ClickHouseClient v3.1.10, 2026-05-21

#### New Feature

* `ClickHouseServerInfo` now exposes additional information reported by the server when opening a connection:
  `ParallelReplicasProtocolVersion` (protocol revision 54471), the list of server settings `Settings` (protocol revision 54474),
  `QueryPlanSerializationVersion` and `ClusterProcessingProtocolVersion` (protocol revision 54479).

#### Miscellaneous

* Update the supported protocol revision to 54483

### Octonica.ClickHouseClient v3.1.9, 2026-05-20

#### New Feature

* `ClickHouseDataReader` and `ClickHouseColumnWriter` now expose the query execution progress reported by the server through the `ExecutionProgress` property
 of type `ClickHouseQueryExecutionProgress`. The progress includes the number of rows and bytes read and written, the total number of rows and bytes to process,
 and the elapsed time ([#109](https://github.com/Octonica/ClickHouseClient/issues/109)).
* Add overload `ClickHouseDataReader.ConfigureColumnReader(int ordinal, IConverterDispatcher readAsDispatcher)` and method
 `ClickHouseDataReader.ConfigureDataReader(IConverterDispatcher readAsDispatcher)` that configure the reader with a type converter callback function provided
 by a dispatcher. A caller can implement a dispatcher for dynamically providing converter functions based on a column's type.

#### Bug Fix

* Fix reading and writing values of type `Variant(T1, ..., TN)`.
* Fix skipping the end-of-stream message received after a progress message when writing data with `ClickHouseColumnWriter` ([#109](https://github.com/Octonica/ClickHouseClient/issues/109)).

#### Miscellaneous

* Update the supported protocol revision to 54470.

### Octonica.ClickHouseClient v3.1.8, 2026-01-20

#### New Feature

* `ClickHouseCommand.ExecuteReader` / `ExecuteReaderAsync` now support DDL and DML queries (`CREATE`, `INSERT`, `DROP`, etc.)
 that don't return a result set. The reader is returned in a closed state with no fields ([#108](https://github.com/Octonica/ClickHouseClient/issues/108)).

### Octonica.ClickHouseClient v3.1.7, 2026-01-19

#### Bug Fix

* Fix `ClickHouseCommand.ExecuteDbDataReader(Async)` throwing exception on DDL queries.

### Octonica.ClickHouseClient v3.1.5, 2025-12-22

#### New Feature

* Add property `ClickHouseCommand.QueryId`. It allows to set a query identifier on the client side. Usually, a query identifier is
 generated by the server, setting it on the client side is not required.
* Add method `ClickHouseDataReader.ConfigureColumnReader` which sets a value cast callback function for the column.
 The callback function is invoked whenever the reader reads a non-null value from the column. This feature could be useful in
 cases when ClickHouseClient doesn't have a built-in type conversion rule, for example, `double -> decimal`, `Guid -> string` or `uint -> int`.

#### Improvement

* Add method `ClickHouseParameterCollection.AddRange` receiving any enumerable collection of `ClickHouseParameter`.
* Improved error handling when opening a connection.

### Octonica.ClickHouseClient v3.1.3, 2024-03-19

#### New Feature

* Add support for the type `Variant(T1, ... ,TN)` ([#84](https://github.com/Octonica/ClickHouseClient/issues/84)).

#### Bug Fix

* Fix writing an empty array or several empty arrays to a column of type `Array(LowCardinality(String))` ([#92](https://github.com/Octonica/ClickHouseClient/issues/92)).

### Octonica.ClickHouseClient v3.1.2, 2024-03-10

#### Bug Fix

* Fix reading columns with the sparse serialization ([#85](https://github.com/Octonica/ClickHouseClient/issues/85)).
* Fix ranges for values of types `DateTime64` and `Date32` ([#66](https://github.com/Octonica/ClickHouseClient/issues/66)).
* Fix writing values of type `IPv6`. The client wrote values to wrong cells when the internal binary buffer was of insufficient size.
* Fix reading values of types `Array(LowCardinality(T))` and `Tuple(..., LowCardinality(T), ...)` ([#86](https://github.com/Octonica/ClickHouseClient/issues/86)).
* Fix writing values of type `Map(LowCardinality(String), T)` ([#86](https://github.com/Octonica/ClickHouseClient/issues/86)).

#### Miscellaneous

* When writing to a column of type `LowCardinality(String)`, the client serializes values in the low cardinality format.
 In previous versions the client passed a column of type `String` instead of `LowCardinality(String)`.

### Octonica.ClickHouseClient v3.1.1, 2024-16-1

#### Backward Incompatible Change

* End support of .NET 5. .NET 5 reached end of support on May 8, 2022.

#### Improvement

* Remove parentheses around parameters in Interpolate mode. It makes possible passing a table comment as a parameter.
* Fix over-allocaction for `(ReadOnly)Memory<T>` ([#83](https://github.com/Octonica/ClickHouseClient/pull/83)).

### Octonica.ClickHouseClient v2.3.2, 2023-12-29

#### New Feature

* Add .NET 8 support.
* Add new parameter mode `Serialize`. In this mode parameters are passed as key-value pairs where values are literals. Parameters are not inlined to the query.
* Add method `ClickHouseDataReader.ConfigureColumnReader` which sets a value cast callback function for the column.
 The callback function is invoked whenever the reader reads a non-null value from the column. This feature could be useful in
 cases when ClickHouseClient doesn't have a built-in type conversion rule, for example, `double -> decimal`, `Guid -> string` or `uint -> int`.
* Add basic support for transactions ([#77](https://github.com/Octonica/ClickHouseClient/issues/77)).
* Add `QuotaKey` to connection settings.
* Add support for native parameters of nested types: `Nullable(T)`, `Array(T)`.
* Password complexity rules are now part of the server info which can be obtained with the property `ServerInfo` of the connection (protocol revision 54461).

#### Bug Fix

* Fix inserting values to nullable enum columns ([#64](https://github.com/Octonica/ClickHouseClient/issues/64)).
* Fix escape sequences for native string parameters.
* Fix `Date32` and `Date` parameters for .NET 5 and .NET Core App 3.1.

#### Improvement

* Add method `ClickHouseParameterCollection.AddRange` receiving any enumerable collection of `ClickHouseParameter`.
* Allow writing byte values to Bool column ([#69](https://github.com/Octonica/ClickHouseClient/issues/69)). Writing 0 as false and any other value as true.
* Better exception handling for missing response. It helps to detect an attempt of establishing HTTP connection.
* Performance improvement: using stackalloc for writing decimal values (.NET 5+) ([#82](https://github.com/Octonica/ClickHouseClient/pull/82)).

#### Miscellaneous

* Update supported protocol revision to 54466.

### Octonica.ClickHouseClient v2.2.11, 2023-01-11

#### Bug Fix

* Fix null reference exception when the garbage collector calls the finalizer for `ClickHouseConnection` ([#70](https://github.com/Octonica/ClickHouseClient/issues/70)).

### Octonica.ClickHouseClient v2.2.10, 2022-12-30

#### New Feature

* Add support for the type `Bool` ([#56](https://github.com/Octonica/ClickHouseClient/issues/56)).

#### Bug Fix

* Return the correct non-generic enumerator for `ClickHouseParameterCollection` (PR [#65](https://github.com/Octonica/ClickHouseClient/pull/65)).

#### Improvement

* Remove arguments with default values from constructors of `ClickHouseConnection`. It makes possible to call the constructor `ClickHouseConnection(sting)` using reflection
 ([#54](https://github.com/Octonica/ClickHouseClient/issues/54)).

### Octonica.ClickHouseClient v2.2.9, 2022-04-27

#### New Feature

* New mode of passing parameters to a query - `Interpolate`. In this mode values are interpolated into the query text as constant literals.
 Parameter mode can be set for a connection (the property `ParametersMode` in the connection string), for a command (the property `ClickHouseCommand.ParametersMode`) or
 for a single parameter (`ClickHouseParameter.ParameterMode`)
 ([#49](https://github.com/Octonica/ClickHouseClient/issues/49), PR [#42](https://github.com/Octonica/ClickHouseClient/pull/42)).

#### Improvement

* Set `DateTimeKind.Unspecified` when cast a value of ClickHouse types `Date` and `Date32` to the .NET type `DateTime` (PR [#45](https://github.com/Octonica/ClickHouseClient/pull/45)).

### Octonica.ClickHouseClient v2.2.8, 2022-01-09

#### Bug Fix

* Fix getting a time zone from IANA code. This fix is only applicable to the .NET 6 version of ClickHouseClient running on Windows ([#40](https://github.com/Octonica/ClickHouseClient/issues/40)).

#### Improvement

* Make possible to open a connection to the server with an unrecognized time zone. The `TimeZoneNotFoundException` may be thrown later when reading
  the column of type `DateTime` or `DateTime64` ([#40](https://github.com/Octonica/ClickHouseClient/issues/40)).

#### Miscellaneous

* Default protocol revision is set to 54452. This change was made because the minimal protocol revison with profile events was updated in the ClickHouse v21.12.

### Octonica.ClickHouseClient v2.2.7, 2021-12-04

#### New Feature

* .NET 6.0 support ([#33](https://github.com/Octonica/ClickHouseClient/issues/33)):
  * New API for time zones. Remove dependency from the package TimeZoneConverter;
  * Change mapping of the ClickHouse type `Date` from `DateTime` to `DateOnly`. This affects the behavior of methods `ClickHouseDataReader.GetValue` and `ClickHouseDataReader.GetValues`;
  * Add the method `ClickHouseDataReader.GetDate` for reading values of types `Date` and `Date32`.
* Add methods to the `ClickHouseDataReader` for reading values of well-known types ([#38](https://github.com/Octonica/ClickHouseClient/issues/38)):
  * `GetBigInteger`;
  * `GetIPAddress`;
  * `GetSByte`;
  * `GetUInt16`;
  * `GetUInt32`;
  * `GetUInt64`.
* Add support for the type `Date32` ([#36](https://github.com/Octonica/ClickHouseClient/issues/36)).
* Add support for profile events. Profile events are disabled by default. To enable it set the value of the property `ClickHouseCommand.IgnoreProfileEvents` to `false`.
 Please note that the method `ClickHouseDataReader.NextResult` (or `NextResultAsync`) should be called for switching between regular data and profile events.

#### Bug Fix

* Fix reading empty values of the type `LowCardinality(String)` ([#37](https://github.com/Octonica/ClickHouseClient/issues/37)).

#### Miscellaneous

* Default protocol revision is set to 54450.

### Octonica.ClickHouseClient release v2.1.2, 2021-11-07

#### New Feature

* Add support for Transport Layer Security (TLS) connection ([#35](https://github.com/Octonica/ClickHouseClient/issues/35)).

### Octonica.ClickHouseClient release v2.1.1, 2021-09-16

#### Backward Incompatible Change

* Classes from the namespace `Octonica.ClickHouseClient` that are now sealed and therefore can't be inherited:
  * `ClickHouseColumnWriter`;
  * `ClickHouseCommand`;
  * `ClickHouseConnection`;
  * `ClickHouseConnectionSettings`;
  * `ClickHouseDataReader`;
  * `ClickHouseParameter`;
  * `ClickHouseParameterCollection`;
  * `ClickHouseServerInfo`;
  * `ClickHouseTableColumnCollection`;
  * `ClickHouseTableProvider`;
  * `ClickHouseTableProviderCollection`.
* Classes, enums and interfaces from the namespace `Octonica.ClickHouseClient.Protocol` that are no longer public:
  * `BlockFieldCodes`;
  * `CompressionAlgorithm`;
  * `IClickHouseTableWriter`;
  * `NullableObjTableColumn<TObj>`.
* The class `ClickHouseColumnSettings` was moved from the namespace `Octonica.ClickHouseClient.Protocol` to the namespace `Octonica.ClickHouseClient`.
* The class `Revisions` from the namespace `Octonica.ClickHouseClient.Protocol` was renamed to `ClickHouseProtocolRevisions`.

#### Improvement

* Add XML documentation comments to the NuGet package.

#### Bug Fix

* Fix reading and writing values of the type `Array(LowCardinality(T))` ([#34](https://github.com/Octonica/ClickHouseClient/issues/34)).
* Fix error handling for `ClickHouseColumnWriter`.

### Octonica.ClickHouseClient release v1.3.1, 2021-07-13

#### New Feature

* Values of the type `FixedString` can be converted to the type `char[]`.
* Values of the type `String` can be converted to types `char[]` and `byte[]`.

#### Miscellaneous

* Basic interfaces of the column reader were modified. Despite these interfaces are public,
  they are supposedly used only by an internal part of ClickHouseClient.

### Octonica.ClickHouseClient release v1.2.1, 2021-06-25

### New Feature

* Add support for user-defined tables in queries. New property `ClickHouseCommand.TableProviders` provides access to a collection of user-defined
  tables associated with the command. See the section *'Table-valued parameters'* of [Parameters](docs/Parameters.md) for details ([#24](https://github.com/Octonica/ClickHouseClient/issues/24)).
* Add property `ClickHouseColumnWriter.MaxBlockSize`. This property allows to set the maximal number of rows which can be sent to the server as
  a single block of data. If an input table contains more rows than `MaxBlockSize` it will be sent to the server by parts ([#26](https://github.com/Octonica/ClickHouseClient/issues/26)).
* Add support for the experimental type `Map(key, value)` ([#31](https://github.com/Octonica/ClickHouseClient/issues/31)).
* Add support for long integer types `Int128`, `UInt128`, `Int256` and `UInt256` ([#27](https://github.com/Octonica/ClickHouseClient/issues/27)).

#### Improvement

* Improve performance of reading and writing values of primitive types.
* Improve connection state management and error handling.

### Octonica.ClickHouseClient release v1.1.13, 2021-05-29

#### Bug Fix

* Fix conversion from `System.Guid` to `UUID`. This bug affected `ClickHouseColumnWriter`.
  It caused writing of corrupted values to a column of type `UUID` ([#29](https://github.com/Octonica/ClickHouseClient/issues/29)).

#### New Feature

* Add method `ClickHouseConnection.TryPing`. This method allows to send 'Ping' message and wait for response from the server.

#### Improvement

* Add cast from `UInt8` to `bool`. `ClickHouseDataReader.GetBoolean` no longer throws an exception for values of type `UInt8`.

### Octonica.ClickHouseClient release v1.1.12, 2021-05-19

#### Backward Incompatible Change

* `ClickHouseDataReader.GetField` and `ClickHouseColumnWriter.GetField` now return `typeof(T)` instead of `typeof(Nullable<T>)` for nullable fields.
  It is possible to get original type of a column from field's type info: `ClickClickHouseDataReader.GetFieldTypeInfo(int ordinal).GetFieldType()`.
* Stricter column type check. `ClickHouseColumnWriter` throws an exception when a type of a column is ambiguous
  (for example, a column's type implements both `IReadOnlyList<int>` and `IReadOnlyList<int?>`).

#### New Feature

* Add support for named tuples.
* Add a way to explicitly set a type of a column. The type could be defined in `ClickHouseColumnSettings`. `ClickHouseDataReader` will try to convert
  a column's value to this type. `ClickHouseColumnWriter` will expect a column to be a collection of items of this type.
* Add support for `IReadOnlyList<object>`, `IList<object>`, `IEnumerable<object>` and `IAsyncEnumerable<object>` to `ClickHouseColumnWriter` ([#21](https://github.com/Octonica/ClickHouseClient/issues/21)).

#### Bug Fix

* Add recognition of escape sequences in enum's item names.

### Octonica.ClickHouseClient release v1.1.9, 2021-05-07

#### New Feature

* Parameters in the format `@paramName` are supported in the text of a query ([#19](https://github.com/Octonica/ClickHouseClient/issues/19)).

### Octonica.ClickHouseClient release v1.1.8, 2021-04-25

#### New Feature

* `ClickHouseCommand.ExecuteDbDataReader` supports non-default command behavior ([#18](https://github.com/Octonica/ClickHouseClient/issues/18)).
* Added method `GetTypeArgument` to the interface `IClickHouseTypeInfo`. This method allows to get additional arguments of the type (scale, precision, timezone, size).

### Octonica.ClickHouseClient release v1.1.7, 2021-03-15

#### Bug Fix

* Fixed error handling for `ClickHouseConnection.Open`. The socket was not properly disposed when error occurred during opening a connection.

### Octonica.ClickHouseClient release v1.1.6, 2021-03-08

#### Backward Incompatible Change

* ClickHouseParameter can't be added to several parameter collections. Use the method `ClickHouseParameter.Clone` to create a parameter's copy which doesn't belong to the collection.

#### New Feature

* Octonica.ClickHouseClient for .NET 5.0 was added to NuGet package.
* Added ClickHouseDbProviderFactory which implements DbProviderFactory.
* `ReadOnlyMemory<char>` or `Memory<char>` can be used instead of `string` when writing values to ClickHouse.
* `ReadOnlyMemory<T>` or `Memory<T>` can be used instead of `T[]` (array of `T`) when writing values to ClickHouse.

#### Bug Fix

* Fixed possible race condition when disposing a connection from different threads ([#16](https://github.com/Octonica/ClickHouseClient/issues/16)).

#### Improvement

* Improved implementation of various classes from `System.Data.Common` namespace, such as `DbConnection`, `DbCommand` and `DbParameter`.

### Octonica.ClickHouseClient release v1.0.17, 2020-12-10

#### Bug Fix

* Fixed execution of queries which affect large (greater than 2^31) number of rows ([#15](https://github.com/Octonica/ClickHouseClient/issues/15)).
* Fixed comparison of parameter's names in ClickHouseParameterCollection.

#### Improvement

* Added public method `ClickHouseParameter.IsValidParameterName` which allows to check if the string can be used as the name of a parameter.

### Octonica.ClickHouseClient release v1.0.14, 2020-12-02

#### Bug Fix

* The driver was incompatible with ClickHouse v2.10 and higher.
* Fixed writing columns from a source which contains more rows than `rowCount`.
* Fixed writing columns from a source which implements `IList<T>` but doesn't implement `IReadOnlyList<T>`.

### Octonica.ClickHouseClient release v1.0.13, 2020-11-11

#### Backward Incompatible Change

* The default name of the client changed from `Octonica.ClickHouse` to `Octonica.ClickHouseClient`.

#### New Feature

* Added type `DateTime64`.
* Implemented methods `NextResult` and `NextResultAsync` in `ClickHouseDataReader`. These methods can be used to read totals and extremes ([#11](https://github.com/Octonica/ClickHouseClient/issues/11)).
* Added `Extremes` property to `ClickHouseCommand`. It allows to toggle `extremes` setting for the query.
* Added `TimeZone` property to `ClickHouseParameter`. It allows to specify the timezone for datetime types.
* Array can be used as the value of command parameter. Added properties `IsArray` and `ArrayRank` to `ClickHouseParameter` ([#14](https://github.com/Octonica/ClickHouseClient/issues/14)).

#### Bug Fix

* The type `UInt64` was mapped to the type `UInt32` in the command parameter.

#### Improvement

* Detection of attempts to connect to ClickHouse server with HTTP protocol ([#10](https://github.com/Octonica/ClickHouseClient/issues/10)).
* `ReadWriteTimeout` is respected in async network operations if `cancellationToken` is not defined (i.e. `CanellationToken.None`).

#### Miscellaneous

* Default protocol revision is set to 54441.

# Functions declared unable to fail

Each row is a function a family declares unable to fail in the modes it names. Every other declared function is
declared able to fail in both modes. A row holds only where no executed edge of the function raises in that
mode (the `failure` test checks the stored edges) and the Spark 4.1.2 evaluation of the expression and its
helpers was read and has no raise path in that mode; the reason names the class and what its evaluation does.
An implicit cast Spark inserts before the call is the coercion's, not the function's.

| function | ANSI | legacy | reason |
|---|---|---|---|
| acos | cannot fail | cannot fail | Acos: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| acosh | cannot fail | cannot fail | Acosh: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| any_value | cannot fail | cannot fail | AnyValue: keeps one value of the group; never raises |
| array | cannot fail | cannot fail | CreateArray: an array of its evaluated arguments; never raises |
| array_compact | cannot fail | cannot fail | ArrayCompact: filters NULL elements out of the array; never raises |
| array_contains | cannot fail | cannot fail | ArrayContains: compares elements with the element type's ordering; never raises |
| array_position | cannot fail | cannot fail | ArrayPosition: compares elements with the element type's ordering; never raises |
| array_size | cannot fail | cannot fail | ArraySize: the element count, -1 or NULL for a NULL input by setting; its errors are analysis checks |
| arrays_overlap | cannot fail | cannot fail | ArraysOverlap: compares elements with the element type's ordering; never raises |
| ascii | cannot fail | cannot fail | Ascii: reads the byte length or the first code point of the UTF8String; never raises |
| asin | cannot fail | cannot fail | Asin: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| asinh | cannot fail | cannot fail | Asinh: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| atan | cannot fail | cannot fail | Atan: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| atan2 | cannot fail | cannot fail | Atan2: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| atanh | cannot fail | cannot fail | Atanh: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| base64 | cannot fail | cannot fail | Base64: a Base64 encoding of the bytes; never raises |
| bin | cannot fail | cannot fail | Bin: java.lang.Long.toBinaryString of the value; never raises |
| bit_and | cannot fail | cannot fail | BitAndAgg: a bitwise AND, OR or XOR of integral values; never raises |
| bit_count | cannot fail | cannot fail | BitwiseCount: java.lang.Long.bitCount of the value or its bits; no checked arithmetic |
| bit_length | cannot fail | cannot fail | BitLength: reads the byte length or the first code point of the UTF8String; never raises |
| bit_or | cannot fail | cannot fail | BitOrAgg: a bitwise AND, OR or XOR of integral values; never raises |
| bit_xor | cannot fail | cannot fail | BitXorAgg: a bitwise AND, OR or XOR of integral values; never raises |
| bool_and | cannot fail | cannot fail | BoolAnd: an AND or OR of booleans; never raises |
| bool_or | cannot fail | cannot fail | BoolOr: an AND or OR of booleans; never raises |
| btrim | cannot fail | cannot fail | StringTrimBoth: removes leading or trailing characters; never raises |
| cbrt | cannot fail | cannot fail | Cbrt: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| chr | cannot fail | cannot fail | Chr: the character of the value modulo 256, empty for a negative value; never raises |
| coalesce | cannot fail | cannot fail | Coalesce: returns one of its evaluated arguments; its errors are analysis checks of the argument types |
| contains | cannot fail | cannot fail | ContainsExpressionBuilder: a substring test of two strings under their collation; never raises |
| corr | cannot fail | cannot fail | Corr: DOUBLE moments; a division by zero gives NULL or NaN, never an exception |
| cos | cannot fail | cannot fail | Cos: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| cosh | cannot fail | cannot fail | Cosh: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| cot | cannot fail | cannot fail | Cot: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| count | cannot fail | cannot fail | Count: adds 1 to a BIGINT buffer per row; never raises |
| count_if | cannot fail | cannot fail | CountIf: adds 1 to a BIGINT buffer per row; never raises |
| covar_pop | cannot fail | cannot fail | CovPopulation: DOUBLE moments; a division by zero gives NULL or NaN, never an exception |
| covar_samp | cannot fail | cannot fail | CovSample: DOUBLE moments; a division by zero gives NULL or NaN, never an exception |
| crc32 | cannot fail | cannot fail | Crc32: a digest of the bytes; an unsupported SHA-2 bit length gives NULL |
| csc | cannot fail | cannot fail | Csc: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| cume_dist | cannot fail | cannot fail | CumeDist: a counter over the ordered window frame; its errors are analysis checks |
| curdate | cannot fail | cannot fail | CurDateExpressionBuilder: replaced by a literal of the query's start before evaluation; never raises |
| current_timezone | cannot fail | cannot fail | CurrentTimeZone: replaced by a literal of the query's start before evaluation; never raises |
| date_trunc | cannot fail | cannot fail | TruncTimestamp: truncates to a level; an unknown level gives NULL |
| dayname | cannot fail | cannot fail | DayName: a field of a date read with DateTimeUtils from days since the epoch; never raises |
| dayofmonth | cannot fail | cannot fail | DayOfMonth: a field of a date read with DateTimeUtils from days since the epoch; never raises |
| dayofweek | cannot fail | cannot fail | DayOfWeek: a field of a date read with DateTimeUtils from days since the epoch; never raises |
| dayofyear | cannot fail | cannot fail | DayOfYear: a field of a date read with DateTimeUtils from days since the epoch; never raises |
| degrees | cannot fail | cannot fail | ToDegrees: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| dense_rank | cannot fail | cannot fail | DenseRank: a counter over the ordered window frame; its errors are analysis checks |
| e | cannot fail | cannot fail | EulerNumber: a DOUBLE constant; evaluation reads no argument |
| endswith | cannot fail | cannot fail | EndsWithExpressionBuilder: a substring test of two strings under their collation; never raises |
| exp | cannot fail | cannot fail | Exp: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| explode | cannot fail | cannot fail | ExplodeExpressionBuilder: emits one row per element or entry; never raises |
| explode_outer | cannot fail | cannot fail | ExplodeExpressionBuilder: emits one row per element or entry; never raises |
| expm1 | cannot fail | cannot fail | Expm1: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| factorial | cannot fail | cannot fail | Factorial: a table read for 0 to 20; any other value or NULL gives NULL |
| find_in_set | cannot fail | cannot fail | FindInSet: an index search in a string; a position below 1 gives 0; never raises |
| first | cannot fail | cannot fail | First: keeps one value of the group; never raises |
| greatest | cannot fail | cannot fail | Greatest: compares evaluated arguments with the ordering of an orderable type; its errors are analysis checks |
| hex | cannot fail | cannot fail | Hex: hex digits of the value's bits or bytes; the errors in its class are analysis checks |
| hour | cannot fail | cannot fail | HourExpressionBuilder: a field of a timestamp or a time read with DateTimeUtils; never raises |
| hypot | cannot fail | cannot fail | Hypot: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| if | cannot fail | cannot fail | If: returns one of its evaluated arguments; its errors are analysis checks of the argument types |
| initcap | cannot fail | cannot fail | InitCap: a case mapping of the UTF8String under its collation; never raises |
| instr | cannot fail | cannot fail | StringInstr: an index search in a string; a position below 1 gives 0; never raises |
| is_valid_utf8 | cannot fail | cannot fail | IsValidUTF8: tests or validates the bytes and returns a boolean or NULL; never raises |
| isnan | cannot fail | cannot fail | IsNaN: a test of the DOUBLE or FLOAT value; never raises |
| kurtosis | cannot fail | cannot fail | Kurtosis: DOUBLE moments; a division by zero gives NULL or NaN, never an exception |
| lag | cannot fail | cannot fail | Lag: reads the row at a fixed offset of the window, or the default; never raises |
| last | cannot fail | cannot fail | Last: keeps one value of the group; never raises |
| lead | cannot fail | cannot fail | Lead: reads the row at a fixed offset of the window, or the default; never raises |
| least | cannot fail | cannot fail | Least: compares evaluated arguments with the ordering of an orderable type; its errors are analysis checks |
| left | cannot fail | cannot fail | Left: a substring by position and length; out-of-range bounds give a shorter or empty string |
| length | cannot fail | cannot fail | Length: reads the byte length or the first code point of the UTF8String; never raises |
| levenshtein | cannot fail | cannot fail | Levenshtein: an edit distance of two strings, -1 past the threshold; its errors are analysis checks |
| ln | cannot fail | cannot fail | Log: java.lang.Math over DOUBLE; an argument at or below the domain's bound gives NULL |
| localtimestamp | cannot fail | cannot fail | LocalTimestamp: replaced by a literal of the query's start before evaluation; never raises |
| locate | cannot fail | cannot fail | StringLocate: an index search in a string; a position below 1 gives 0; never raises |
| log | cannot fail | cannot fail | Logarithm: java.lang.Math over DOUBLE; an argument at or below the domain's bound gives NULL |
| log10 | cannot fail | cannot fail | Log10: java.lang.Math over DOUBLE; an argument at or below the domain's bound gives NULL |
| log1p | cannot fail | cannot fail | Log1p: java.lang.Math over DOUBLE; an argument at or below the domain's bound gives NULL |
| log2 | cannot fail | cannot fail | Log2: java.lang.Math over DOUBLE; an argument at or below the domain's bound gives NULL |
| lower | cannot fail | cannot fail | Lower: a case mapping of the UTF8String under its collation; never raises |
| ltrim | cannot fail | cannot fail | StringTrimLeft: removes leading or trailing characters; never raises |
| luhn_check | cannot fail | cannot fail | Luhncheck: a Luhn checksum over the digits; a non-digit gives false |
| map_contains_key | cannot fail | cannot fail | MapContainsKey: a key search with the key type's ordering; never raises |
| map_entries | cannot fail | cannot fail | MapEntries: a view of the map's key or value arrays; never raises |
| map_keys | cannot fail | cannot fail | MapKeys: a view of the map's key or value arrays; never raises |
| map_values | cannot fail | cannot fail | MapValues: a view of the map's key or value arrays; never raises |
| max | cannot fail | cannot fail | Max: keeps the least or greatest value with the type's ordering; never raises |
| max_by | cannot fail | cannot fail | MaxBy: keeps the least or greatest value with the type's ordering; never raises |
| md5 | cannot fail | cannot fail | Md5: a digest of the bytes; an unsupported SHA-2 bit length gives NULL |
| min | cannot fail | cannot fail | Min: keeps the least or greatest value with the type's ordering; never raises |
| min_by | cannot fail | cannot fail | MinBy: keeps the least or greatest value with the type's ordering; never raises |
| minute | cannot fail | cannot fail | MinuteExpressionBuilder: a field of a timestamp or a time read with DateTimeUtils; never raises |
| month | cannot fail | cannot fail | Month: a field of a date read with DateTimeUtils from days since the epoch; never raises |
| monthname | cannot fail | cannot fail | MonthName: a field of a date read with DateTimeUtils from days since the epoch; never raises |
| months_between | cannot fail | cannot fail | MonthsBetween: a DOUBLE difference of two timestamps' months; never raises |
| named_struct | cannot fail | cannot fail | CreateNamedStruct: a row of its evaluated values; its errors are analysis checks of the names |
| ntile | cannot fail | cannot fail | NTile: a counter over the ordered window frame; its errors are analysis checks |
| nvl | cannot fail | cannot fail | Nvl: returns one of its evaluated arguments; its errors are analysis checks of the argument types |
| nvl2 | cannot fail | cannot fail | Nvl2: returns one of its evaluated arguments; its errors are analysis checks of the argument types |
| octet_length | cannot fail | cannot fail | OctetLength: reads the byte length or the first code point of the UTF8String; never raises |
| percent_rank | cannot fail | cannot fail | PercentRank: a counter over the ordered window frame; its errors are analysis checks |
| pi | cannot fail | cannot fail | Pi: a DOUBLE constant; evaluation reads no argument |
| posexplode | cannot fail | cannot fail | PosExplodeExpressionBuilder: emits one row per element or entry; never raises |
| posexplode_outer | cannot fail | cannot fail | PosExplodeExpressionBuilder: emits one row per element or entry; never raises |
| power | cannot fail | cannot fail | Pow: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| quarter | cannot fail | cannot fail | Quarter: a field of a date read with DateTimeUtils from days since the epoch; never raises |
| quote | cannot fail | cannot fail | Quote: wraps the string in quotes and escapes quotes; never raises |
| radians | cannot fail | cannot fail | ToRadians: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| rand | cannot fail | cannot fail | Rand: the next value of an XORShiftRandom seeded at analysis; never raises |
| randn | cannot fail | cannot fail | Randn: the next value of an XORShiftRandom seeded at analysis; never raises |
| rank | cannot fail | cannot fail | Rank: a counter over the ordered window frame; its errors are analysis checks |
| replace | cannot fail | cannot fail | StringReplace: replaces characters or substrings of a string; never raises |
| reverse | cannot fail | cannot fail | Reverse: a reversed copy of the string or array, the same size; never raises |
| rint | cannot fail | cannot fail | Rint: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| row_number | cannot fail | cannot fail | RowNumber: a counter over the ordered window frame; its errors are analysis checks |
| rtrim | cannot fail | cannot fail | StringTrimRight: removes leading or trailing characters; never raises |
| sec | cannot fail | cannot fail | Sec: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| second | cannot fail | cannot fail | SecondExpressionBuilder: a field of a timestamp or a time read with DateTimeUtils; never raises |
| sha1 | cannot fail | cannot fail | Sha1: a digest of the bytes; an unsupported SHA-2 bit length gives NULL |
| sha2 | cannot fail | cannot fail | Sha2: a digest of the bytes; an unsupported SHA-2 bit length gives NULL |
| shiftleft | cannot fail | cannot fail | ShiftLeft: a shift of INT or BIGINT by the low bits of the count; no checked arithmetic |
| shiftright | cannot fail | cannot fail | ShiftRight: a shift of INT or BIGINT by the low bits of the count; no checked arithmetic |
| shiftrightunsigned | cannot fail | cannot fail | ShiftRightUnsigned: a shift of INT or BIGINT by the low bits of the count; no checked arithmetic |
| shuffle | cannot fail | cannot fail | Shuffle: a permutation of the array from a seeded generator; never raises |
| signum | cannot fail | cannot fail | Signum: Math.signum over DOUBLE or the sign of an interval's value; no checked arithmetic |
| sin | cannot fail | cannot fail | Sin: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| sinh | cannot fail | cannot fail | Sinh: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| size | cannot fail | cannot fail | Size: the element count, -1 or NULL for a NULL input by setting; its errors are analysis checks |
| skewness | cannot fail | cannot fail | Skewness: DOUBLE moments; a division by zero gives NULL or NaN, never an exception |
| sort_array | cannot fail | cannot fail | SortArray: sorts the elements with the element type's ordering; never raises |
| soundex | cannot fail | cannot fail | SoundEx: a Soundex code of the string, the input unchanged when it has no letter; never raises |
| sqrt | cannot fail | cannot fail | Sqrt: java.lang.Math.sqrt over DOUBLE; a negative argument gives NaN |
| startswith | cannot fail | cannot fail | StartsWithExpressionBuilder: a substring test of two strings under their collation; never raises |
| stddev | cannot fail | cannot fail | StddevSamp: DOUBLE moments; a division by zero gives NULL or NaN, never an exception |
| stddev_pop | cannot fail | cannot fail | StddevPop: DOUBLE moments; a division by zero gives NULL or NaN, never an exception |
| substring | cannot fail | cannot fail | Substring: a substring by position and length; out-of-range bounds give a shorter or empty string |
| tan | cannot fail | cannot fail | Tan: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| tanh | cannot fail | cannot fail | Tanh: java.lang.Math over DOUBLE; an argument out of the domain gives NaN or infinity, never an exception |
| translate | cannot fail | cannot fail | StringTranslate: replaces characters or substrings of a string; never raises |
| trim | cannot fail | cannot fail | StringTrim: removes leading or trailing characters; never raises |
| trunc | cannot fail | cannot fail | TruncDate: truncates to a level; an unknown level gives NULL |
| try_add | cannot fail | cannot fail | TryAdd: TryEval runs the operator and returns NULL for any exception it raises |
| try_divide | cannot fail | cannot fail | TryDivide: TryEval runs the operator and returns NULL for any exception it raises |
| try_mod | cannot fail | cannot fail | TryMod: TryEval runs the operator and returns NULL for any exception it raises |
| try_multiply | cannot fail | cannot fail | TryMultiply: TryEval runs the operator and returns NULL for any exception it raises |
| try_subtract | cannot fail | cannot fail | TrySubtract: TryEval runs the operator and returns NULL for any exception it raises |
| try_validate_utf8 | cannot fail | cannot fail | TryValidateUTF8: tests or validates the bytes and returns a boolean or NULL; never raises |
| typeof | cannot fail | cannot fail | TypeOf: the argument's type name, fixed at analysis; never raises |
| unix_date | cannot fail | cannot fail | UnixDate: days or microseconds divided by a unit with Math.floorDiv; never raises |
| unix_micros | cannot fail | cannot fail | UnixMicros: days or microseconds divided by a unit with Math.floorDiv; never raises |
| unix_millis | cannot fail | cannot fail | UnixMillis: days or microseconds divided by a unit with Math.floorDiv; never raises |
| unix_seconds | cannot fail | cannot fail | UnixSeconds: days or microseconds divided by a unit with Math.floorDiv; never raises |
| upper | cannot fail | cannot fail | Upper: a case mapping of the UTF8String under its collation; never raises |
| uuid | cannot fail | cannot fail | Uuid: a random UUID from a seeded generator; never raises |
| var_pop | cannot fail | cannot fail | VariancePop: DOUBLE moments; a division by zero gives NULL or NaN, never an exception |
| variance | cannot fail | cannot fail | VarianceSamp: DOUBLE moments; a division by zero gives NULL or NaN, never an exception |
| weekday | cannot fail | cannot fail | WeekDay: a field of a date read with DateTimeUtils from days since the epoch; never raises |
| weekofyear | cannot fail | cannot fail | WeekOfYear: a field of a date read with DateTimeUtils from days since the epoch; never raises |
| year | cannot fail | cannot fail | Year: a field of a date read with DateTimeUtils from days since the epoch; never raises |
| zeroifnull | cannot fail | cannot fail | ZeroIfNull: returns one of its evaluated arguments; its errors are analysis checks of the argument types |

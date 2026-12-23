<!--
    Copyright 2026 Aiven Oy and project contributors

    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

    SPDX-License-Identifier: Apache-2.0
-->

## Design

The implementation uses Apicurio's Apache-2.0 Protobuf serde and mapping code,
but never calls an Apicurio registry. The converter sits between Kafka Connect
and a Karapace (Confluent-compatible) Schema Registry:

```
+---------------------------------------------------------------------+
| Kafka Connect worker                                                |
|                                                                     |
|  +---------------------------------------------------------------+  |
|  | Aiven Kafka Connect Protobuf Converter (Apache-2.0)           |  |
|  |                                                               |  |
|  |  ProtobufConverter --- LogicalTypes, SchemaTextAdapter        |  |
|  |         |                                                     |  |
|  |         v                                                     |  |
|  |  KarapaceProtobufSerde     (wire format, message indexes)     |  |
|  |         |                                                     |  |
|  |         v                                                     |  |
|  |  KarapaceSchemaResolver --> KarapaceRegistryClient            |  |
|  +---------|--------------------------------|--------------------+  |
|            |                                |                       |
|            v                                v                       |
|  +--------------------------+   +--------------------------------+  |
|  | Apicurio (Apache-2.0)    |   | Confluent (Apache-2.0)         |  |
|  |                          |   |                                |  |
|  | Protobuf serde and       |   | kafka-schema-registry-client   |  |
|  | ProtobufData: Connect    |   | (RestService, REST calls only) |  |
|  | Struct/Schema <->        |   |                                |  |
|  | DynamicMessage           |   |                                |  |
|  +--------------------------+   +----------------|---------------+  |
+---------------------------------------------------|-----------------+
                                                    | HTTP
                                                    v
                                         +----------------------+
                                         | Karapace Schema      |
                                         | Registry             |
                                         +----------------------+
```

The Aiven classes drive both libraries: Apicurio converts between Connect data
and Protobuf messages, and the Confluent client is only used to talk to the
registry. No Apicurio registry is involved.

- `ConverterConfig` – normalises plain and `key.converter.` / `value.converter.`
  settings and forces the schema-registry wire-format options.
- `KarapaceProtobufSerde` – subclasses Apicurio's Protobuf serializer and
  deserializer to replace Apicurio's type-reference preamble with the message
  indexes used by the schema-registry wire format.
- `KarapaceRegistryClient` – thin adapter over Confluent's Apache-2.0
  `RestService` (`POST /subjects/.../versions`, `POST /subjects/...`,
  `GET /schemas/ids/{id}`, `GET /subjects/{subject}/versions/{version}`).
- `KarapaceSchemaResolver` – Apicurio `SchemaResolver` that registers/looks up
  schemas by subject and resolves schemas by global id, recursively fetching
  referenced schemas by subject and version, with caches.
- `LogicalTypes` – maps well-known Protobuf types, such as `Timestamp`,
  wrappers, `Date`, `Time` and `Decimal`, to and from Connect types (see
  Logical types below).
- `MessageIndexes` – reads/writes the varint index array and selects a
  descriptor from it.
- `ProtobufConfigDef` – the converter's `ConfigDef`: the Schema Registry URL,
  schema auto-registration, subject name strategies and basic authentication.
  The configuration page is generated from it.
- `ProtobufConverter` – Kafka Connect `Converter` entry point.
- `ProtobufData` (Apicurio) – maps Connect `Struct`/`Schema` values to and from
  `DynamicMessage`.
- `SchemaTextAdapter` – adapts parsed schemas before descriptors are built, so
  that `int8`/`int16` fields (an `int32` field with a `connect.type` option) and
  maps (a nested `<Name>Entry` message with `key = 1` and `value = 2` used by a
  `repeated` field) are read back as Connect types, and so that the scale of a
  `Decimal` field (from its `(confluent.field_meta)` option) reaches the reader.
  The schema text exchanged with the registry is never changed.
- `StandardSchemaNaming` – makes the generated Protobuf schema use the Connect
  schema name as the top-level message name, which Apicurio's `ProtobufData`
  would otherwise change, and replaces the marker messages used for logical
  types before the schema is registered.
- `SubjectNameStrategy` – maps topic, key/value role, and record name to the
  registry subject.

Apicurio's HTTP adapters (Vert.x/Netty) and unused Avro/JSON converter jars are
excluded from the dependency tree. Only the Apache-2.0 Confluent
`kafka-schema-registry-client` is used; no Confluent Community License
converter, serializer, or Protobuf provider is on the classpath.


## Reading nested layouts

Schemas registered with a nested layout are decoded to the original Connect
types:

- an `int32` field with a `connect.type` option of `int8` or `int16` is read as
  `INT8`/`INT16`;
- a nested `<Name>Entry` message with exactly `key = 1` and `value = 2` that is
  used by a `repeated` field is read as a map, even if it was written as an
  array of structs.

Nullability is not affected: a field is optional only if the registered schema
marks it `optional`.

## Logical types

The mapping follows other Protobuf converters with their default settings:

| Protobuf | Connect |
| --- | --- |
| `google.protobuf.Timestamp` field | optional `Timestamp`; `null` when the field is not set |
| `google.type.Date`, `google.type.TimeOfDay` or `confluent.type.Decimal` field | optional `Date`, `Time` or `Decimal`; `null` when the field is not set |
| record that is a `StringValue`, `Int32Value`, `Int64Value`, `UInt32Value`, `UInt64Value`, `FloatValue`, `DoubleValue`, `BoolValue` or `BytesValue` | `STRING`, `INT32`, `INT64`, `INT64`, `INT64`, `FLOAT32`, `FLOAT64`, `BOOLEAN`, `BYTES` |
| wrapper used as a field of a message (also list item or map value) | optional primitive as above, `null` when the field is not set |

On writes, a `Timestamp` becomes a `google.protobuf.Timestamp` that is imported
from `google/protobuf/timestamp.proto` (seconds and nanoseconds, so the
millisecond value is exact, also before 1970), and a record with a primitive
schema is written as the matching wrapper message, registered in the
`google.protobuf` package as other Protobuf converters do. `Date`, `Time` and
`Decimal` are read, but writing them is not supported. Apicurio's `ProtobufData` only
knows structs and primitives, so `Timestamp` fields are written as a marker message that
`StandardSchemaNaming` replaces with the well-known type before the schema is
registered; the payload is identical.

## Wire format

Every non-null record is written as:

```
0x00 | 4-byte schema id (big endian) | message indexes | Protobuf payload
```

Message indexes are zig-zag varints: first the number of indexes, then one
varint per index. The first index selects a top-level message in the schema;
further indexes walk nested messages. An empty index array means "first
top-level message". The converter writes an explicit `0` index for that case
and reads both forms.

The converter deliberately does not write any Apicurio-specific Kafka headers
or type references; those are not part of the schema-registry wire format.
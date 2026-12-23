/*
 * Copyright 2026 Aiven Oy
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
package io.aiven.kafka.connect.protobuf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Label;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Type;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Empty;
import com.google.protobuf.Message;
import com.google.protobuf.StringValue;
import com.google.protobuf.Timestamp;
import com.google.protobuf.TimestampProto;
import com.google.protobuf.WrappersProto;
import io.apicurio.registry.resolver.ParsedSchema;
import io.apicurio.registry.resolver.ParsedSchemaImpl;
import io.apicurio.registry.resolver.SchemaLookupResult;
import io.apicurio.registry.resolver.SchemaParser;
import io.apicurio.registry.resolver.SchemaResolver;
import io.apicurio.registry.resolver.client.RegistryClientFacade;
import io.apicurio.registry.resolver.data.Record;
import io.apicurio.registry.resolver.strategy.ArtifactReference;
import io.apicurio.registry.resolver.strategy.ArtifactReferenceResolverStrategy;
import io.apicurio.registry.serde.kafka.KafkaSerializer;
import io.apicurio.registry.serde.protobuf.ProtobufSchemaParser;
import io.apicurio.registry.utils.converter.protobuf.ProtobufData;
import io.apicurio.registry.utils.protobuf.schema.FileDescriptorUtils;
import io.apicurio.registry.utils.protobuf.schema.ProtobufSchema;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ProtobufConverterTest {

  private static final ObjectMapper JSON = new ObjectMapper();

  private MockSchemaRegistry registry;
  private ProtobufConverter converter;

  @BeforeEach
  void setUp() throws IOException {
    registry = new MockSchemaRegistry();
    converter = new ProtobufConverter();
  }

  @AfterEach
  void tearDown() {
    converter.close();
    registry.close();
  }

  @Test
  void roundTripsConnectStructUsingKarapaceWireFormat() throws IOException {
    converter.configure(config(false), false);

    final Schema schema =
        SchemaBuilder.struct()
            .name("com.example.User")
            .field("name", Schema.STRING_SCHEMA)
            .field("age", Schema.OPTIONAL_INT32_SCHEMA)
            .build();
    final Struct value = new Struct(schema).put("name", "Ada").put("age", 36);

    final byte[] bytes = converter.fromConnectData("users", schema, value);
    assertNotNull(bytes);

    final ByteBuffer buffer = ByteBuffer.wrap(bytes);
    assertEquals((byte) 0, buffer.get(), "magic byte");
    final int id = buffer.getInt();
    assertEquals(1, id);

    final byte[] remainder = new byte[bytes.length - 5];
    System.arraycopy(bytes, 5, remainder, 0, remainder.length);
    assertEquals(List.of(0), MessageIndexes.read(new ByteArrayInputStream(remainder)));

    final SchemaAndValue decoded = converter.toConnectData("users", bytes);
    assertEquals(schema, decoded.schema());
    final Struct decodedValue = (Struct) decoded.value();
    assertEquals("Ada", decodedValue.getString("name"));
    assertEquals(36, decodedValue.getInt32("age").intValue());

    assertEquals(
        List.of("POST /subjects/users-value/versions", "GET /schemas/ids/1"),
        registry.requestPaths());
  }

  @Test
  void usesConnectSchemaNameAsTopLevelMessageForValue() {
    converter.configure(config(false), false);

    final Schema schema =
        SchemaBuilder.struct().name("students").field("name", Schema.STRING_SCHEMA).build();
    final Struct value = new Struct(schema).put("name", "Ada");

    final byte[] bytes =
        converter.fromConnectData("jdbc-pg-source-studentsstudents", schema, value);
    assertNotNull(bytes);

    final String proto = registry.schemaForSubject("jdbc-pg-source-studentsstudents-value");
    assertFalse(proto.contains("package "), proto);
    assertTrue(proto.contains("message students"), proto);
    assertFalse(proto.contains("message Value"), proto);

    final SchemaAndValue decoded =
        converter.toConnectData("jdbc-pg-source-studentsstudents", bytes);
    assertEquals("students", decoded.schema().name());
    assertEquals("Ada", ((Struct) decoded.value()).getString("name"));
  }

  @Test
  void usesConnectSchemaNameAsTopLevelMessageForKey() {
    converter.configure(config(true), true);

    final Schema schema =
        SchemaBuilder.struct().name("students").field("id", Schema.STRING_SCHEMA).build();
    final Struct value = new Struct(schema).put("id", "s1");

    final byte[] bytes =
        converter.fromConnectData("jdbc-pg-source-studentsstudents", schema, value);
    assertNotNull(bytes);

    final String proto = registry.schemaForSubject("jdbc-pg-source-studentsstudents-key");
    assertFalse(proto.contains("package "), proto);
    assertTrue(proto.contains("message students"), proto);
    assertFalse(proto.contains("message Key"), proto);
  }

  @Test
  void preservesQualifiedSchemaNameParts() {
    converter.configure(config(false), false);

    final Schema schema =
        SchemaBuilder.struct().name("com.example.user").field("name", Schema.STRING_SCHEMA).build();
    final Struct value = new Struct(schema).put("name", "Ada");

    final byte[] bytes = converter.fromConnectData("users", schema, value);
    assertNotNull(bytes);

    final String proto = registry.schemaForSubject("users-value");
    assertTrue(proto.contains("package com.example;"), proto);
    assertTrue(proto.contains("message user"), proto);
    assertFalse(proto.contains("message User"), proto);

    final SchemaAndValue decoded = converter.toConnectData("users", bytes);
    assertEquals("com.example.user", decoded.schema().name());
  }

  @Test
  void usesRecordNameStrategy() {
    final Map<String, Object> configs = config(false);
    configs.put(ConverterConfig.VALUE_SUBJECT_NAME_STRATEGY, "RecordNameStrategy");
    converter.configure(configs, false);

    final Schema schema =
        SchemaBuilder.struct().name("com.example.User").field("name", Schema.STRING_SCHEMA).build();
    final Struct value = new Struct(schema).put("name", "Ada");

    final byte[] bytes = converter.fromConnectData("users", schema, value);
    assertNotNull(bytes);

    final String proto = registry.schemaForSubject("com.example.User");
    assertNotNull(proto);
    assertTrue(proto.contains("message User"), proto);

    final SchemaAndValue decoded = converter.toConnectData("users", bytes);
    assertEquals("com.example.User", decoded.schema().name());
    assertEquals("Ada", ((Struct) decoded.value()).getString("name"));
    assertEquals(
        List.of("POST /subjects/com.example.User/versions", "GET /schemas/ids/1"),
        registry.requestPaths());
  }

  @Test
  void usesRecordNameStrategyForUnqualifiedSchema() {
    final Map<String, Object> configs = config(false);
    configs.put(ConverterConfig.VALUE_SUBJECT_NAME_STRATEGY, "RecordNameStrategy");
    converter.configure(configs, false);

    final Schema schema =
        SchemaBuilder.struct().name("students").field("name", Schema.STRING_SCHEMA).build();
    final byte[] bytes =
        converter.fromConnectData("users", schema, new Struct(schema).put("name", "Ada"));

    assertNotNull(bytes);
    assertEquals(List.of("POST /subjects/students/versions"), registry.requestPaths());
  }

  @Test
  void usesTopicRecordNameStrategy() {
    final Map<String, Object> configs = config(false);
    configs.put(ConverterConfig.VALUE_SUBJECT_NAME_STRATEGY, "TopicRecordNameStrategy");
    converter.configure(configs, false);

    final Schema schema =
        SchemaBuilder.struct().name("com.example.User").field("name", Schema.STRING_SCHEMA).build();
    final byte[] bytes =
        converter.fromConnectData("users", schema, new Struct(schema).put("name", "Ada"));

    assertNotNull(bytes);
    assertEquals(
        List.of("POST /subjects/users-com.example.User/versions"), registry.requestPaths());
  }

  @Test
  void looksUpSchemaUsingConfiguredSubjectNameStrategy() {
    final Map<String, Object> configs = config(false);
    configs.put(ConverterConfig.AUTO_REGISTER_SCHEMAS, "false");
    configs.put(ConverterConfig.VALUE_SUBJECT_NAME_STRATEGY, "RecordNameStrategy");
    converter.configure(configs, false);
    registry.preRegister("com.example.User", "com.example.User", "name");

    final Schema schema =
        SchemaBuilder.struct().name("com.example.User").field("name", Schema.STRING_SCHEMA).build();
    final byte[] bytes =
        converter.fromConnectData("users", schema, new Struct(schema).put("name", "Ada"));

    assertNotNull(bytes);
    assertEquals(List.of("POST /subjects/com.example.User"), registry.requestPaths());
  }

  @Test
  void acceptsRoleSpecificSubjectNameStrategyForKeys() {
    final Map<String, Object> configs = new HashMap<>();
    configs.put("key.converter." + ConverterConfig.SCHEMA_REGISTRY_URL, registry.url());
    configs.put("key.converter.key.subject.name.strategy", "RecordNameStrategy");
    converter.configure(configs, true);

    final Schema schema =
        SchemaBuilder.struct().name("com.example.Key").field("id", Schema.STRING_SCHEMA).build();
    final byte[] bytes =
        converter.fromConnectData("users", schema, new Struct(schema).put("id", "k1"));

    assertNotNull(bytes);
    assertEquals(List.of("POST /subjects/com.example.Key/versions"), registry.requestPaths());
  }

  @Test
  void acceptsRoleSpecificSubjectNameStrategyForValues() {
    final Map<String, Object> configs = config(false);
    configs.put("value.converter.value.subject.name.strategy", "TopicRecordNameStrategy");
    converter.configure(configs, false);

    final Schema schema =
        SchemaBuilder.struct().name("com.example.User").field("name", Schema.STRING_SCHEMA).build();
    final byte[] bytes =
        converter.fromConnectData("users", schema, new Struct(schema).put("name", "Ada"));

    assertNotNull(bytes);
    assertEquals(
        List.of("POST /subjects/users-com.example.User/versions"), registry.requestPaths());
  }

  @Test
  void acceptsUnprefixedRoleSpecificSubjectNameStrategyForValues() {
    final Map<String, Object> configs = config(false);
    // Kafka Connect strips the value.converter. prefix before calling the converter.
    configs.put(ConverterConfig.VALUE_SUBJECT_NAME_STRATEGY, "TopicRecordNameStrategy");
    converter.configure(configs, false);

    final Schema schema =
        SchemaBuilder.struct().name("com.example.User").field("name", Schema.STRING_SCHEMA).build();
    final byte[] bytes =
        converter.fromConnectData("users", schema, new Struct(schema).put("name", "Ada"));

    assertNotNull(bytes);
    assertEquals(
        List.of("POST /subjects/users-com.example.User/versions"), registry.requestPaths());
  }

  @Test
  void ignoresGenericSubjectNameStrategyForKeys() {
    final Map<String, Object> configs = new HashMap<>();
    configs.put("key.converter." + ConverterConfig.SCHEMA_REGISTRY_URL, registry.url());
    configs.put("key.converter.subject.name.strategy", "RecordNameStrategy");
    configs.put("subject.name.strategy", "RecordNameStrategy");
    converter.configure(configs, true);

    final Schema schema =
        SchemaBuilder.struct().name("com.example.Key").field("id", Schema.STRING_SCHEMA).build();
    final byte[] bytes =
        converter.fromConnectData("users", schema, new Struct(schema).put("id", "k1"));

    assertNotNull(bytes);
    assertEquals(List.of("POST /subjects/users-key/versions"), registry.requestPaths());
  }

  @Test
  void ignoresGenericSubjectNameStrategyForValues() {
    final Map<String, Object> configs = config(false);
    configs.put("value.converter.subject.name.strategy", "RecordNameStrategy");
    configs.put("subject.name.strategy", "RecordNameStrategy");
    converter.configure(configs, false);

    final Schema schema =
        SchemaBuilder.struct().name("com.example.User").field("name", Schema.STRING_SCHEMA).build();
    final byte[] bytes =
        converter.fromConnectData("users", schema, new Struct(schema).put("name", "Ada"));

    assertNotNull(bytes);
    assertEquals(List.of("POST /subjects/users-value/versions"), registry.requestPaths());
  }

  @Test
  void prefixedRoleSpecificSubjectNameStrategyTakesPrecedence() {
    final Map<String, Object> configs = config(false);
    configs.put(ConverterConfig.VALUE_SUBJECT_NAME_STRATEGY, "RecordNameStrategy");
    configs.put("value.converter.value.subject.name.strategy", "TopicRecordNameStrategy");
    converter.configure(configs, false);

    final Schema schema =
        SchemaBuilder.struct().name("com.example.User").field("name", Schema.STRING_SCHEMA).build();
    final byte[] bytes =
        converter.fromConnectData("users", schema, new Struct(schema).put("name", "Ada"));

    assertNotNull(bytes);
    assertEquals(
        List.of("POST /subjects/users-com.example.User/versions"), registry.requestPaths());
  }

  @Test
  void rejectsUnknownRoleSpecificSubjectNameStrategy() {
    final Map<String, Object> configs = config(false);
    configs.put(ConverterConfig.VALUE_SUBJECT_NAME_STRATEGY, "Unknown");

    final ConfigException error =
        assertThrows(ConfigException.class, () -> converter.configure(configs, false));
    assertTrue(error.getMessage().contains(ConverterConfig.VALUE_SUBJECT_NAME_STRATEGY));
  }

  @Test
  void normalizesSchemasWithGeneratedSiblingMessages() {
    converter.configure(config(false), false);

    final Schema nested =
        SchemaBuilder.struct()
            .name("com.example.Address")
            .field("city", Schema.STRING_SCHEMA)
            .build();
    final Schema schema = SchemaBuilder.struct().name("students").field("value", nested).build();
    final Struct value = new Struct(schema).put("value", new Struct(nested).put("city", "Paris"));

    final byte[] bytes = converter.fromConnectData("users", schema, value);
    assertNotNull(bytes);

    final String proto = registry.schemaForSubject("users-value");
    assertFalse(proto.contains("package "), proto);
    assertTrue(proto.contains("message students"), proto);
    assertTrue(proto.contains("message Value2"), proto);

    final SchemaAndValue decoded = converter.toConnectData("users", bytes);
    assertEquals("students", decoded.schema().name());
    final Struct decodedValue = (Struct) decoded.value();
    final Struct decodedNested = decodedValue.getStruct("value");
    assertEquals("Paris", decodedNested.getString("city"));
  }

  @Test
  void usesStandardDefaultNameForUnnamedSchema() {
    converter.configure(config(false), false);

    final Schema schema = SchemaBuilder.struct().field("name", Schema.STRING_SCHEMA).build();
    final Struct value = new Struct(schema).put("name", "Ada");

    final byte[] bytes = converter.fromConnectData("users", schema, value);
    assertNotNull(bytes);

    final String proto = registry.schemaForSubject("users-value");
    assertFalse(proto.contains("package "), proto);
    assertTrue(proto.contains("message ConnectDefault1"), proto);
    assertFalse(proto.contains("message Value"), proto);

    final SchemaAndValue decoded = converter.toConnectData("users", bytes);
    assertEquals("ConnectDefault1", decoded.schema().name());
  }

  @Test
  void readsWrapperMessagesFromTheirOwnPosition() {
    converter.configure(config(false), true);
    registry.addSchema(
        1,
        """
        syntax = "proto3";
        package google.protobuf;

        message DoubleValue {
          double value = 1;
        }
        message FloatValue {
          float value = 1;
        }
        message Int64Value {
          int64 value = 1;
        }
        message UInt64Value {
          uint64 value = 1;
        }
        message Int32Value {
          int32 value = 1;
        }
        message UInt32Value {
          uint32 value = 1;
        }
        message BoolValue {
          bool value = 1;
        }
        message StringValue {
          string value = 1;
        }
        message BytesValue {
          bytes value = 1;
        }
        """,
        List.of());

    final SchemaAndValue string =
        converter.toConnectData("users", HexFormat.of().parseHex("0000000001020e0a0568656c6c6f"));
    assertEquals(Schema.Type.STRING, string.schema().type());
    assertEquals("hello", string.value());

    final SchemaAndValue int32 =
        converter.toConnectData("users", HexFormat.of().parseHex("00000000010208082a"));
    assertEquals(Schema.Type.INT32, int32.schema().type());
    assertEquals(42, int32.value());

    final SchemaAndValue int64 =
        converter.toConnectData("users", HexFormat.of().parseHex("000000000102040805"));
    assertEquals(Schema.Type.INT64, int64.schema().type());
    assertEquals(5L, int64.value());

    final SchemaAndValue bool =
        converter.toConnectData("users", HexFormat.of().parseHex("0000000001020c0801"));
    assertEquals(Schema.Type.BOOLEAN, bool.schema().type());
    assertEquals(true, bool.value());

    final SchemaAndValue bytes =
        converter.toConnectData("users", HexFormat.of().parseHex("000000000102100a020102"));
    assertEquals(Schema.Type.BYTES, bytes.schema().type());
    assertEquals(ByteBuffer.wrap(new byte[] {1, 2}), bytes.value());

    final SchemaAndValue first =
        converter.toConnectData("users", HexFormat.of().parseHex("00000000010009000000000000f83f"));
    assertEquals(Schema.Type.FLOAT64, first.schema().type());
    assertEquals(1.5, first.value());
  }

  @Test
  void readsInt8AndMapWrittenWithNestedLayoutAndFieldOptions() {
    converter.configure(config(false), false);
    registry.addSchema(
        1,
        """
        syntax = "proto3";

        message students {
          int32 small = 1 [(confluent.field_meta) = {
            params: [
              {
                key: "connect.type",
                value: "int8"
              }
            ]
          }];
          repeated ConnectDefault1Entry scores = 2;
          Address address = 3;

          message ConnectDefault1Entry {
            string key = 1;
            int32 value = 2;
          }
          message Address {
            string city = 1;
          }
        }
        """,
        List.of());

    final byte[] bytes =
        HexFormat.of().parseHex("000000000100080512080a046d61746810071a070a055061726973");

    final SchemaAndValue decoded = converter.toConnectData("users", bytes);
    assertEquals(Schema.Type.INT8, decoded.schema().field("small").schema().type());
    assertEquals(Schema.Type.MAP, decoded.schema().field("scores").schema().type());
    final Struct value = (Struct) decoded.value();
    assertEquals((byte) 5, value.get("small"));
    assertEquals(Map.of("math", 7), value.get("scores"));
    assertEquals("Paris", value.getStruct("address").getString("city"));
  }

  @Test
  void readsKarapacePayloadWithOmittedMessageIndexes() throws IOException {
    converter.configure(config(false), false);
    registry.preRegister("users-value", "com.example.User", "name");

    // The Protobuf wire format used by Karapace permits an empty message-indexes array,
    // meaning "first top-level message".
    final byte[] bytes = wire(1, List.of(), stringMessage("User", "name", "Ada"));

    final SchemaAndValue decoded = converter.toConnectData("users", bytes);
    final Schema schema =
        SchemaBuilder.struct().name("com.example.User").field("name", Schema.STRING_SCHEMA).build();
    assertEquals(schema, decoded.schema());
    assertEquals("Ada", ((Struct) decoded.value()).getString("name"));
    assertEquals(List.of("GET /schemas/ids/1"), registry.requestPaths());
  }

  @Test
  void readsReferencedSchemasRecursivelyWithWellKnownTypes() throws IOException {
    converter.configure(config(false), false);
    registry.addSchema(
        1,
        """
        syntax = "proto3";
        package common;
        import "imports/header.proto";
        import "imports/unused.proto";
        import "google/protobuf/wrappers.proto";
        import "google/protobuf/timestamp.proto";
        message Unrelated { string ignored = 1; }
        message Event {
          optional string name = 1;
          common.Header header = 2;
          google.protobuf.StringValue label = 3;
          google.protobuf.Timestamp timestamp = 4;
        }
        """,
        List.of(
            reference("imports/header.proto", "header/subject", 2),
            reference("imports/unused.proto", "unused", 1)));
    registry.addVersion(
        "header/subject",
        2,
        """
        syntax = "proto3";
        package common;
        import "imports/detail.proto";
        message Header { Detail detail = 1; }
        """,
        List.of(reference("imports/detail.proto", "detail", 3)));
    registry.addVersion(
        "detail",
        3,
        """
        syntax = "proto3";
        package common;
        message Detail { string id = 1; }
        """,
        List.of());
    registry.addVersion(
        "unused",
        1,
        """
        syntax = "proto3";
        package other;
        enum Unused { UNKNOWN = 0; }
        """,
        List.of());

    final FileDescriptor file =
        protoFile(
            "event.proto",
            "common",
            List.of(WrappersProto.getDescriptor(), TimestampProto.getDescriptor()),
            messageType("Unrelated", field("ignored", 1, Type.TYPE_STRING)),
            messageType(
                "Event",
                field("name", 1, Type.TYPE_STRING),
                field("header", 2, ".common.Header"),
                field("label", 3, ".google.protobuf.StringValue"),
                field("timestamp", 4, ".google.protobuf.Timestamp")),
            messageType("Header", field("detail", 1, ".common.Detail")),
            messageType("Detail", field("id", 1, Type.TYPE_STRING)));
    final byte[] bytes =
        wire(
            1,
            dynamic(
                file.findMessageTypeByName("Event"),
                "name",
                "Ada",
                "header",
                dynamic(
                    file.findMessageTypeByName("Header"),
                    "detail",
                    dynamic(file.findMessageTypeByName("Detail"), "id", "X")),
                "label",
                StringValue.of("Y"),
                "timestamp",
                Timestamp.newBuilder().setSeconds(42).build()));
    final SchemaAndValue decoded = converter.toConnectData("events", bytes);
    final Struct event = (Struct) decoded.value();
    assertEquals("Ada", event.getString("name"));
    assertTrue(decoded.schema().field("name").schema().isOptional());
    assertEquals("X", event.getStruct("header").getStruct("detail").getString("id"));
    assertEquals("Y", event.getString("label"));
    assertEquals(new java.util.Date(42_000L), event.get("timestamp"));
    converter.toConnectData("events", bytes);
    assertEquals(
        List.of(
            "GET /schemas/ids/1",
            "GET /subjects/header%2Fsubject/versions/2",
            "GET /subjects/detail/versions/3",
            "GET /subjects/unused/versions/1"),
        registry.requestPaths());
  }

  @Test
  void roundTripsTimestampAsGoogleProtobufTimestamp() {
    converter.configure(config(false), false);

    final Schema schema =
        SchemaBuilder.struct()
            .name("com.example.Event")
            .field("name", Schema.STRING_SCHEMA)
            .field("created", org.apache.kafka.connect.data.Timestamp.SCHEMA)
            .field("deleted", org.apache.kafka.connect.data.Timestamp.builder().optional().build())
            .field(
                "history",
                SchemaBuilder.array(org.apache.kafka.connect.data.Timestamp.SCHEMA).build())
            .build();
    final java.util.Date created = new java.util.Date(1_700_000_000_123L);
    final java.util.Date before = new java.util.Date(-1_500L);
    final Struct value =
        new Struct(schema)
            .put("name", "login")
            .put("created", created)
            .put("history", List.of(before, created));

    final byte[] bytes = converter.fromConnectData("events", schema, value);

    final String proto = registry.schemaForSubject("events-value");
    assertTrue(proto.contains("import \"google/protobuf/timestamp.proto\";"), proto);
    assertTrue(proto.contains(".google.protobuf.Timestamp created"), proto);
    assertTrue(proto.contains("repeated .google.protobuf.Timestamp history"), proto);
    assertFalse(proto.contains("__timestamp"), proto);

    final SchemaAndValue decoded = converter.toConnectData("events", bytes);
    final Struct event = (Struct) decoded.value();
    assertEquals("login", event.getString("name"));
    assertEquals(created, event.get("created"));
    assertNull(event.get("deleted"));
    assertEquals(List.of(before, created), event.get("history"));
    assertEquals(
        org.apache.kafka.connect.data.Timestamp.LOGICAL_NAME,
        decoded.schema().field("created").schema().name());
  }

  @Test
  void writesWrappersForPrimitiveRootSchemas() {
    converter.configure(config(false), false);

    final byte[] string = converter.fromConnectData("t", Schema.STRING_SCHEMA, "hello");
    assertEquals("google.protobuf.StringValue", registeredName("t-value"));
    final SchemaAndValue decodedString = converter.toConnectData("t", string);
    assertEquals(Schema.Type.STRING, decodedString.schema().type());
    assertEquals("hello", decodedString.value());

    final SchemaAndValue int64 =
        converter.toConnectData("t", converter.fromConnectData("t", Schema.INT64_SCHEMA, 5L));
    assertEquals(Schema.Type.INT64, int64.schema().type());
    assertEquals(5L, int64.value());
  }

  @Test
  void readsWrapperRecordsAsPrimitives() {
    converter.configure(config(false), true);
    registry.addSchema(
        1,
        """
        syntax = "proto3";
        package google.protobuf;

        message Int64Value {
          int64 value = 1;
        }
        message StringValue {
          string value = 1;
        }
        """,
        List.of());

    final SchemaAndValue string =
        converter.toConnectData("users", HexFormat.of().parseHex("000000000102020a0568656c6c6f"));
    assertEquals(Schema.Type.STRING, string.schema().type());
    assertEquals("hello", string.value());
  }

  @Test
  void rejectsTimestampAsWriteRoot() {
    converter.configure(config(false), false);

    assertThrows(
        org.apache.kafka.connect.errors.DataException.class,
        () ->
            converter.fromConnectData(
                "events", org.apache.kafka.connect.data.Timestamp.SCHEMA, new java.util.Date(5)));
  }

  @Test
  void roundTripsTimestampsInMapValues() {
    converter.configure(config(false), false);
    final Schema schema =
        SchemaBuilder.struct()
            .name("com.example.Audit")
            .field(
                "seen",
                SchemaBuilder.map(
                        Schema.STRING_SCHEMA, org.apache.kafka.connect.data.Timestamp.SCHEMA)
                    .build())
            .build();
    final java.util.Date date = new java.util.Date(1_700_000_000_123L);
    final Struct value = new Struct(schema).put("seen", Map.of("a", date));

    final byte[] bytes = converter.fromConnectData("audit", schema, value);

    final Struct decoded = (Struct) converter.toConnectData("audit", bytes).value();
    assertEquals(Map.of("a", date), decoded.get("seen"));
  }

  @Test
  void readsTimestampFieldsAsLogicalTypes() throws IOException {
    converter.configure(config(false), false);
    registry.addSchema(
        1,
        """
        syntax = "proto3";
        package common;
        import "google/protobuf/timestamp.proto";
        import "google/protobuf/wrappers.proto";
        message Event {
          google.protobuf.Timestamp timestamp = 1;
          google.protobuf.Timestamp missing = 2;
          google.protobuf.StringValue label = 3;
        }
        """,
        List.of());
    final FileDescriptor file =
        protoFile(
            "event.proto",
            "common",
            List.of(WrappersProto.getDescriptor(), TimestampProto.getDescriptor()),
            messageType(
                "Event",
                field("timestamp", 1, ".google.protobuf.Timestamp"),
                field("missing", 2, ".google.protobuf.Timestamp"),
                field("label", 3, ".google.protobuf.StringValue")));
    final byte[] bytes =
        wire(
            1,
            dynamic(
                file.findMessageTypeByName("Event"),
                "timestamp",
                Timestamp.newBuilder().setSeconds(42).setNanos(5_000_000).build(),
                "label",
                StringValue.of("Y")));

    final SchemaAndValue decoded = converter.toConnectData("events", bytes);
    final Struct event = (Struct) decoded.value();
    assertEquals(new java.util.Date(42_005L), event.get("timestamp"));
    assertNull(event.get("missing"));
    assertEquals("Y", event.getString("label"));
    assertTrue(decoded.schema().field("timestamp").schema().isOptional());
  }

  @Test
  void readsWrapperFieldsAsOptionalPrimitives() throws IOException {
    converter.configure(config(false), false);
    registry.addSchema(
        1,
        """
        syntax = "proto3";
        package common;
        import "google/protobuf/wrappers.proto";
        message Event {
          google.protobuf.StringValue label = 1;
          google.protobuf.StringValue missing = 2;
          google.protobuf.UInt32Value count = 3;
          google.protobuf.Int32Value small = 4;
          google.protobuf.BytesValue blob = 5;
          google.protobuf.BoolValue flag = 6;
          repeated google.protobuf.StringValue labels = 7;
          map<string, google.protobuf.Int64Value> totals = 8;
        }
        """,
        List.of());
    final DescriptorProto entry =
        messageType(
                "TotalsEntry",
                field("key", 1, Type.TYPE_STRING),
                field("value", 2, ".google.protobuf.Int64Value"))
            .toBuilder()
            .setOptions(
                com.google.protobuf.DescriptorProtos.MessageOptions.newBuilder().setMapEntry(true))
            .build();
    final DescriptorProto event =
        messageType(
                "Event",
                field("label", 1, ".google.protobuf.StringValue"),
                field("missing", 2, ".google.protobuf.StringValue"),
                field("count", 3, ".google.protobuf.UInt32Value"),
                field("small", 4, ".google.protobuf.Int32Value"),
                field("blob", 5, ".google.protobuf.BytesValue"),
                field("flag", 6, ".google.protobuf.BoolValue"),
                field("labels", 7, ".google.protobuf.StringValue").setLabel(Label.LABEL_REPEATED),
                field("totals", 8, ".common.Event.TotalsEntry").setLabel(Label.LABEL_REPEATED))
            .toBuilder()
            .addNestedType(entry)
            .build();
    final FileDescriptor file =
        protoFile("event.proto", "common", List.of(WrappersProto.getDescriptor()), event);
    final Descriptor eventType = file.findMessageTypeByName("Event");
    final Descriptor entryType = eventType.findNestedTypeByName("TotalsEntry");
    final byte[] bytes =
        wire(
            1,
            DynamicMessage.newBuilder(eventType)
                .setField(eventType.findFieldByName("label"), StringValue.of("Y"))
                .setField(
                    eventType.findFieldByName("count"),
                    com.google.protobuf.UInt32Value.of(0xF0000000))
                .setField(eventType.findFieldByName("small"), com.google.protobuf.Int32Value.of(0))
                .setField(
                    eventType.findFieldByName("blob"),
                    com.google.protobuf.BytesValue.of(ByteString.copyFromUtf8("ab")))
                .setField(
                    eventType.findFieldByName("flag"), com.google.protobuf.BoolValue.of(false))
                .addRepeatedField(eventType.findFieldByName("labels"), StringValue.of("a"))
                .addRepeatedField(eventType.findFieldByName("labels"), StringValue.of(""))
                .addRepeatedField(
                    eventType.findFieldByName("totals"),
                    dynamic(entryType, "key", "k", "value", com.google.protobuf.Int64Value.of(7L)))
                .build());

    final SchemaAndValue decoded = converter.toConnectData("events", bytes);
    final Schema schema = decoded.schema();
    final Struct event1 = (Struct) decoded.value();
    assertEquals("Y", event1.getString("label"));
    assertNull(event1.get("missing"));
    assertEquals(0xF0000000L, event1.get("count"));
    assertEquals(0, event1.get("small"));
    assertEquals(java.nio.ByteBuffer.wrap("ab".getBytes()), event1.get("blob"));
    assertEquals(false, event1.get("flag"));
    assertEquals(List.of("a", ""), event1.get("labels"));
    assertEquals(Map.of("k", 7L), event1.get("totals"));

    assertEquals(Schema.Type.STRING, schema.field("label").schema().type());
    assertTrue(schema.field("label").schema().isOptional());
    assertEquals(Schema.Type.STRING, schema.field("missing").schema().type());
    assertEquals(Schema.Type.INT64, schema.field("count").schema().type());
    assertEquals(Schema.Type.INT32, schema.field("small").schema().type());
    assertEquals(Schema.Type.BYTES, schema.field("blob").schema().type());
    assertEquals(Schema.Type.BOOLEAN, schema.field("flag").schema().type());
    assertEquals(Schema.Type.STRING, schema.field("labels").schema().valueSchema().type());
    assertEquals(Schema.Type.INT64, schema.field("totals").schema().valueSchema().type());
    assertTrue(schema.field("totals").schema().valueSchema().isOptional());
  }

  @Test
  void readsMapWithRepeatedKeysUsingTheLastEntry() throws IOException {
    converter.configure(config(false), false);
    registry.addSchema(
        1,
        """
        syntax = "proto3";
        package common;
        import "google/protobuf/timestamp.proto";
        message Inner { google.protobuf.Timestamp ts = 1; }
        message Event { map<string, Inner> entries = 1; }
        """,
        List.of());
    final DescriptorProto entry =
        messageType(
                "EntriesEntry",
                field("key", 1, Type.TYPE_STRING),
                field("value", 2, ".common.Inner"))
            .toBuilder()
            .setOptions(
                com.google.protobuf.DescriptorProtos.MessageOptions.newBuilder().setMapEntry(true))
            .build();
    final DescriptorProto event =
        messageType(
                "Event",
                field("entries", 1, ".common.Event.EntriesEntry").setLabel(Label.LABEL_REPEATED))
            .toBuilder()
            .addNestedType(entry)
            .build();
    final FileDescriptor file =
        protoFile(
            "event.proto",
            "common",
            List.of(TimestampProto.getDescriptor()),
            messageType("Inner", field("ts", 1, ".google.protobuf.Timestamp")),
            event);
    final Descriptor inner = file.findMessageTypeByName("Inner");
    final Descriptor eventType = file.findMessageTypeByName("Event");
    final Descriptor entryType = eventType.findNestedTypeByName("EntriesEntry");
    final Message unset = dynamic(inner);
    final Message noon = dynamic(inner, "ts", Timestamp.newBuilder().setSeconds(12).build());
    final Message afternoon = dynamic(inner, "ts", Timestamp.newBuilder().setSeconds(13).build());
    final byte[] bytes =
        wire(
            1,
            DynamicMessage.newBuilder(eventType)
                .addRepeatedField(
                    eventType.findFieldByName("entries"),
                    dynamic(entryType, "key", "a", "value", unset))
                .addRepeatedField(
                    eventType.findFieldByName("entries"),
                    dynamic(entryType, "key", "b", "value", noon))
                .addRepeatedField(
                    eventType.findFieldByName("entries"),
                    dynamic(entryType, "key", "a", "value", afternoon))
                .build());

    final Struct decoded = (Struct) converter.toConnectData("events", bytes).value();
    final Map<?, ?> entries = (Map<?, ?>) decoded.get("entries");
    assertEquals(List.of("a", "b"), List.copyOf(entries.keySet()));
    assertEquals(new java.util.Date(13_000L), ((Struct) entries.get("a")).get("ts"));
    assertEquals(new java.util.Date(12_000L), ((Struct) entries.get("b")).get("ts"));
  }

  @Test
  void rejectsWritingUnsupportedLogicalTypesAsRecords() {
    converter.configure(config(false), false);
    final java.util.Date date = new java.util.Date(86_400_000L);

    final DataException dateError =
        assertThrows(
            DataException.class,
            () ->
                converter.fromConnectData(
                    "events", org.apache.kafka.connect.data.Date.SCHEMA, date));
    assertTrue(dateError.getMessage().contains("org.apache.kafka.connect.data.Date"));
    assertThrows(
        DataException.class,
        () -> converter.fromConnectData("events", org.apache.kafka.connect.data.Time.SCHEMA, date));
    assertThrows(
        DataException.class,
        () ->
            converter.fromConnectData(
                "events",
                org.apache.kafka.connect.data.Decimal.schema(2),
                new java.math.BigDecimal("1.23")));
    assertThrows(
        DataException.class,
        () ->
            converter.fromConnectData(
                "events", org.apache.kafka.connect.data.Timestamp.SCHEMA, date));
    assertEquals(List.of(), registry.requestPaths());
  }

  @Test
  void rejectsWritingUnsupportedLogicalTypesInFieldsWithTheFieldPath() {
    converter.configure(config(false), false);
    final Schema date = org.apache.kafka.connect.data.Date.SCHEMA;
    final Schema inner = SchemaBuilder.struct().name("Inner").field("when", date).build();
    final Schema decimal = org.apache.kafka.connect.data.Decimal.schema(2);

    final Map<String, Schema> schemas = new java.util.LinkedHashMap<>();
    schemas.put("day", SchemaBuilder.struct().field("day", date).build());
    schemas.put(
        "time",
        SchemaBuilder.struct().field("time", org.apache.kafka.connect.data.Time.SCHEMA).build());
    schemas.put("price", SchemaBuilder.struct().field("price", decimal).build());
    schemas.put("optional", SchemaBuilder.struct().field("optional", optionalOf(date)).build());
    schemas.put("nested.when", SchemaBuilder.struct().field("nested", inner).build());
    schemas.put(
        "days[]", SchemaBuilder.struct().field("days", SchemaBuilder.array(date).build()).build());
    schemas.put(
        "byDay{value}",
        SchemaBuilder.struct()
            .field("byDay", SchemaBuilder.map(Schema.STRING_SCHEMA, date).build())
            .build());
    schemas.put(
        "byDay{key}",
        SchemaBuilder.struct()
            .field("byDay", SchemaBuilder.map(date, Schema.STRING_SCHEMA).build())
            .build());
    schemas.put(
        "list[].when",
        SchemaBuilder.struct().field("list", SchemaBuilder.array(inner).build()).build());

    schemas.forEach(
        (path, schema) -> {
          final DataException error =
              assertThrows(
                  DataException.class,
                  () -> converter.fromConnectData("events", schema, new Struct(schema)),
                  path);
          assertTrue(error.getMessage().contains("in field '" + path + "'"), error.getMessage());
          assertTrue(error.getMessage().startsWith("Writing logical type "), error.getMessage());
        });
    assertEquals(List.of(), registry.requestPaths());
  }

  private static Schema optionalOf(Schema schema) {
    return new SchemaBuilder(schema.type()).name(schema.name()).version(1).optional().build();
  }

  @Test
  void rejectsStructsThatLookLikeATimestampMarker() {
    converter.configure(config(false), false);
    final Schema numbers =
        SchemaBuilder.struct()
            .name("Look")
            .field("__timestamp_seconds", Schema.INT64_SCHEMA)
            .field("__timestamp_nanos", Schema.INT32_SCHEMA)
            .build();
    final Schema strings =
        SchemaBuilder.struct()
            .name("Look")
            .field("__timestamp_seconds", Schema.STRING_SCHEMA)
            .field("__timestamp_nanos", Schema.STRING_SCHEMA)
            .build();

    final Struct numbersValue =
        new Struct(numbers).put("__timestamp_seconds", 5L).put("__timestamp_nanos", 7);
    final Struct stringsValue =
        new Struct(strings).put("__timestamp_seconds", "a").put("__timestamp_nanos", "b");

    for (Struct lookValue : List.of(numbersValue, stringsValue)) {
      final Schema look = lookValue.schema();
      final Schema outer = SchemaBuilder.struct().name("Outer").field("look", look).build();
      final DataException error =
          assertThrows(
              DataException.class,
              () ->
                  converter.fromConnectData(
                      "events", outer, new Struct(outer).put("look", lookValue)));
      assertTrue(error.getMessage().contains("in field 'look'"), error.getMessage());
      assertTrue(error.getMessage().contains("reserved"), error.getMessage());
    }
    assertThrows(
        DataException.class, () -> converter.fromConnectData("events", numbers, numbersValue));
    assertEquals(List.of(), registry.requestPaths());
  }

  @Test
  void writesStructsThatOnlyShareOneNameWithATimestampMarker() {
    converter.configure(config(false), false);
    final Schema schema =
        SchemaBuilder.struct()
            .name("Partial")
            .field("__timestamp_seconds", Schema.INT64_SCHEMA)
            .field("other", Schema.INT32_SCHEMA)
            .build();

    final byte[] bytes =
        converter.fromConnectData(
            "events", schema, new Struct(schema).put("__timestamp_seconds", 5L).put("other", 7));

    final Struct decoded = (Struct) converter.toConnectData("events", bytes).value();
    assertEquals(5L, decoded.get("__timestamp_seconds"));
    assertEquals(7, decoded.get("other"));
  }

  @Test
  void writesPrimitiveRecordsWithACustomSchemaName() {
    converter.configure(config(false), false);
    final Schema schema = SchemaBuilder.int32().name("com.acme.Custom").build();

    final byte[] bytes = converter.fromConnectData("events", schema, 5);

    final SchemaAndValue decoded = converter.toConnectData("events", bytes);
    assertEquals(Schema.Type.INT32, decoded.schema().type());
    assertEquals(5, decoded.value());
  }

  @Test
  void readsTheSameSchemaInstanceForEveryRecordOfASchema() {
    converter.configure(config(false), false);
    final Schema schema =
        SchemaBuilder.struct()
            .name("WithTs")
            .field("name", Schema.STRING_SCHEMA)
            .field("at", org.apache.kafka.connect.data.Timestamp.SCHEMA)
            .build();
    final Struct value = new Struct(schema).put("name", "a").put("at", new java.util.Date(1_000L));
    final byte[] bytes = converter.fromConnectData("events", schema, value);

    final SchemaAndValue first = converter.toConnectData("events", bytes);
    final SchemaAndValue second = converter.toConnectData("events", bytes);

    assertSame(first.schema(), second.schema());
    assertEquals(first.value(), second.value());
    assertSame(first.schema(), ((Struct) second.value()).schema());
  }

  @Test
  void readsMessagesNamedLikeWrappersWithAnotherFieldTypeAsStructs() {
    converter.configure(config(false), true);
    registry.addSchema(
        1,
        """
        syntax = "proto3";
        package google.protobuf;

        message StringValue {
          bytes value = 1;
        }
        """,
        List.of());
    registry.addSchema(
        2,
        """
        syntax = "proto3";
        package google.protobuf;

        message Int32Value {
          string value = 1;
        }
        """,
        List.of());

    final SchemaAndValue bytes =
        converter.toConnectData("users", HexFormat.of().parseHex("0000000001000a03616263"));
    assertEquals(Schema.Type.STRUCT, bytes.schema().type());
    assertEquals(Schema.Type.BYTES, bytes.schema().field("value").schema().type());
    assertArrayEquals(
        "abc".getBytes(StandardCharsets.UTF_8), (byte[]) ((Struct) bytes.value()).get("value"));

    final SchemaAndValue string =
        converter.toConnectData("users", HexFormat.of().parseHex("0000000002000a0137"));
    assertEquals(Schema.Type.STRUCT, string.schema().type());
    assertEquals("7", ((Struct) string.value()).get("value"));
  }

  @Test
  void readsWrapperNamedFieldsWithAnotherFieldTypeAsStructs() {
    converter.configure(config(false), true);
    registry.addSchema(
        1,
        """
        syntax = "proto3";
        package google.protobuf;

        message StringValue {
          bytes value = 1;
        }
        message Holder {
          StringValue label = 1;
        }
        """,
        List.of());

    final SchemaAndValue decoded =
        converter.toConnectData("users", HexFormat.of().parseHex("000000000102020a050a03616263"));

    final Struct label = (Struct) ((Struct) decoded.value()).get("label");
    assertEquals(Schema.Type.STRUCT, decoded.schema().field("label").schema().type());
    assertArrayEquals("abc".getBytes(StandardCharsets.UTF_8), (byte[]) label.get("value"));
  }

  @Test
  void readsDateTimeAndDecimalFieldsAsLogicalTypes() throws IOException {
    converter.configure(config(false), false);
    registerDecimalSchema(
        1,
        """
        message Event {
          google.type.Date day = 1;
          google.type.Date missing = 2;
          google.type.TimeOfDay at = 3;
          confluent.type.Decimal price = 4 [(confluent.field_meta) = {
            params: [
              { key: "precision", value: "10" },
              { key: "scale", value: "2" }
            ]
          }];
          confluent.type.Decimal plain = 5;
          repeated google.type.Date days = 6;
        }
        """);
    final Descriptor event =
        eventType(
            messageType(
                "Event",
                field("day", 1, ".google.type.Date"),
                field("missing", 2, ".google.type.Date"),
                field("at", 3, ".google.type.TimeOfDay"),
                field("price", 4, ".confluent.type.Decimal"),
                field("plain", 5, ".confluent.type.Decimal"),
                field("days", 6, ".google.type.Date").setLabel(Label.LABEL_REPEATED)));
    final byte[] bytes =
        wire(
            1,
            dynamic(
                event,
                "day",
                dynamic(
                    wellKnown("google/type/date.proto", "Date"),
                    "year",
                    2024,
                    "month",
                    2,
                    "day",
                    29),
                "at",
                dynamic(
                    wellKnown("google/type/timeofday.proto", "TimeOfDay"),
                    "hours",
                    13,
                    "minutes",
                    5,
                    "seconds",
                    7,
                    "nanos",
                    123_999_999),
                "price",
                dynamic(
                    decimalType(),
                    "value",
                    ByteString.copyFrom(new java.math.BigInteger("12345").toByteArray()),
                    "precision",
                    10,
                    "scale",
                    2),
                "plain",
                dynamic(
                    decimalType(),
                    "value",
                    ByteString.copyFrom(new java.math.BigInteger("-5").toByteArray()),
                    "scale",
                    0)));

    final SchemaAndValue decoded = converter.toConnectData("events", bytes);
    final Struct value = (Struct) decoded.value();
    final Schema schema = decoded.schema();

    assertEquals(
        java.util.Date.from(java.time.Instant.parse("2024-02-29T00:00:00Z")), value.get("day"));
    assertNull(value.get("missing"));
    assertEquals(new java.util.Date(((13 * 60 + 5) * 60 + 7) * 1_000L + 123), value.get("at"));
    assertEquals(new java.math.BigDecimal("123.45"), value.get("price"));
    assertEquals(new java.math.BigDecimal("-5"), value.get("plain"));
    assertEquals(List.of(), value.get("days"));

    assertEquals(
        org.apache.kafka.connect.data.Date.LOGICAL_NAME, schema.field("day").schema().name());
    assertTrue(schema.field("day").schema().isOptional());
    assertEquals(
        org.apache.kafka.connect.data.Time.LOGICAL_NAME, schema.field("at").schema().name());
    assertEquals(
        org.apache.kafka.connect.data.Date.LOGICAL_NAME,
        schema.field("days").schema().valueSchema().name());
    final Schema price = schema.field("price").schema();
    assertEquals(org.apache.kafka.connect.data.Decimal.LOGICAL_NAME, price.name());
    assertEquals("2", price.parameters().get(org.apache.kafka.connect.data.Decimal.SCALE_FIELD));
    assertEquals("10", price.parameters().get("connect.decimal.precision"));
    assertTrue(price.isOptional());
    final Schema plain = schema.field("plain").schema();
    assertEquals("0", plain.parameters().get(org.apache.kafka.connect.data.Decimal.SCALE_FIELD));
    assertFalse(plain.parameters().containsKey("connect.decimal.precision"));
  }

  @Test
  void readsDateTimeAndDecimalAsMapValues() throws IOException {
    converter.configure(config(false), false);
    registerDecimalSchema(
        1,
        """
        message Event {
          map<string, google.type.Date> days = 1;
          map<string, confluent.type.Decimal> prices = 2;
          repeated confluent.type.Decimal totals = 3 [(confluent.field_meta) = {
            params: [ { key: "scale", value: "3" } ]
          }];
        }
        """);
    final Descriptor event =
        eventType(
            messageType(
                    "Event",
                    field("days", 1, ".common.Event.DaysEntry").setLabel(Label.LABEL_REPEATED),
                    field("prices", 2, ".common.Event.PricesEntry").setLabel(Label.LABEL_REPEATED),
                    field("totals", 3, ".confluent.type.Decimal").setLabel(Label.LABEL_REPEATED))
                .toBuilder()
                .addNestedType(mapEntry("DaysEntry", field("value", 2, ".google.type.Date")))
                .addNestedType(
                    mapEntry("PricesEntry", field("value", 2, ".confluent.type.Decimal")))
                .build());
    final Descriptor daysEntry = event.findFieldByName("days").getMessageType();
    final Descriptor pricesEntry = event.findFieldByName("prices").getMessageType();
    final byte[] bytes =
        wire(
            1,
            DynamicMessage.newBuilder(event)
                .addRepeatedField(
                    event.findFieldByName("days"),
                    dynamic(
                        daysEntry,
                        "key",
                        "a",
                        "value",
                        dynamic(
                            wellKnown("google/type/date.proto", "Date"),
                            "year",
                            1970,
                            "month",
                            1,
                            "day",
                            2)))
                .addRepeatedField(
                    event.findFieldByName("prices"),
                    dynamic(
                        pricesEntry,
                        "key",
                        "p",
                        "value",
                        dynamic(
                            decimalType(),
                            "value",
                            ByteString.copyFrom(new java.math.BigInteger("1500").toByteArray()),
                            "scale",
                            3)))
                .addRepeatedField(
                    event.findFieldByName("totals"),
                    dynamic(
                        decimalType(),
                        "value",
                        ByteString.copyFrom(new java.math.BigInteger("7").toByteArray()),
                        "scale",
                        3))
                .build());

    final SchemaAndValue decoded = converter.toConnectData("events", bytes);
    final Struct value = (Struct) decoded.value();

    assertEquals(Map.of("a", new java.util.Date(86_400_000L)), value.get("days"));
    assertEquals(Map.of("p", new java.math.BigDecimal("1.500")), value.get("prices"));
    assertEquals(List.of(new java.math.BigDecimal("0.007")), value.get("totals"));
    assertEquals(
        "3",
        decoded
            .schema()
            .field("totals")
            .schema()
            .valueSchema()
            .parameters()
            .get(org.apache.kafka.connect.data.Decimal.SCALE_FIELD));
    // A field option cannot be set on the value of a map, so its scale is 0.
    assertEquals(
        "0",
        decoded
            .schema()
            .field("prices")
            .schema()
            .valueSchema()
            .parameters()
            .get(org.apache.kafka.connect.data.Decimal.SCALE_FIELD));
  }

  @Test
  void readsTheDecimalScaleOfEachSchemaWithTheSameShape() throws IOException {
    converter.configure(config(false), false);
    for (int scale : List.of(2, 4)) {
      registerDecimalSchema(
          scale,
          """
          message Event {
            confluent.type.Decimal price = 1 [(confluent.field_meta) = {
              params: [ { key: "scale", value: "%d" } ]
            }];
          }
          """
              .formatted(scale));
      final byte[] bytes =
          wire(
              scale,
              dynamic(
                  eventType(messageType("Event", field("price", 1, ".confluent.type.Decimal"))),
                  "price",
                  dynamic(
                      decimalType(),
                      "value",
                      ByteString.copyFrom(new java.math.BigInteger("100").toByteArray()),
                      "scale",
                      scale)));

      final SchemaAndValue decoded = converter.toConnectData("events", bytes);

      assertEquals(
          Integer.toString(scale),
          decoded
              .schema()
              .field("price")
              .schema()
              .parameters()
              .get(org.apache.kafka.connect.data.Decimal.SCALE_FIELD));
    }
  }

  @Test
  void rejectsInvalidDatesAndTimesWithTheirValues() throws IOException {
    converter.configure(config(false), false);
    registerDecimalSchema(
        1,
        """
        message Event {
          google.type.Date day = 1;
          google.type.TimeOfDay at = 3;
        }
        """);
    final Descriptor event =
        eventType(
            messageType(
                "Event",
                field("day", 1, ".google.type.Date"),
                field("at", 3, ".google.type.TimeOfDay")));

    final DataException date =
        assertThrows(
            DataException.class,
            () ->
                converter.toConnectData(
                    "events",
                    wire(
                        1,
                        dynamic(
                            event,
                            "day",
                            dynamic(
                                wellKnown("google/type/date.proto", "Date"),
                                "year",
                                2024,
                                "month",
                                13,
                                "day",
                                1)))));
    assertTrue(date.getMessage().contains("Invalid Date: year=2024, month=13, day=1"));

    final DataException time =
        assertThrows(
            DataException.class,
            () ->
                converter.toConnectData(
                    "events",
                    wire(
                        1,
                        dynamic(
                            event,
                            "at",
                            dynamic(
                                wellKnown("google/type/timeofday.proto", "TimeOfDay"),
                                "hours",
                                25)))));
    assertTrue(time.getMessage().contains("Invalid TimeOfDay: hours=25"));
  }

  @Test
  void readsMessagesNamedLikeDateAndTimeWithOtherFieldsAsStructs() {
    converter.configure(config(false), false);
    registry.addSchema(
        1,
        """
        syntax = "proto3";
        package google.type;

        message Date {
          string year = 1;
        }
        message Holder {
          Date day = 1;
        }
        """,
        List.of());

    final SchemaAndValue decoded =
        converter.toConnectData("events", HexFormat.of().parseHex("000000000102020a050a03616263"));

    assertEquals(Schema.Type.STRUCT, decoded.schema().field("day").schema().type());
    assertEquals("abc", ((Struct) ((Struct) decoded.value()).get("day")).get("year"));
  }

  private static Descriptor eventType(DescriptorProto event) {
    return protoFile(
            "event.proto",
            "common",
            List.of(
                wellKnown("google/type/date.proto", "Date").getFile(),
                wellKnown("google/type/timeofday.proto", "TimeOfDay").getFile(),
                decimalType().getFile()),
            event)
        .findMessageTypeByName("Event");
  }

  private static Descriptor wellKnown(String file, String message) {
    return java.util.Arrays.stream(FileDescriptorUtils.baseDependencies())
        .filter(dependency -> dependency.getName().equals(file))
        .findFirst()
        .orElseThrow()
        .findMessageTypeByName(message);
  }

  private static Descriptor decimalType() {
    return protoFile(
            "confluent/type/decimal.proto",
            "confluent.type",
            List.of(),
            messageType(
                "Decimal",
                field("value", 1, Type.TYPE_BYTES),
                field("precision", 2, Type.TYPE_UINT32),
                field("scale", 3, Type.TYPE_INT32)))
        .findMessageTypeByName("Decimal");
  }

  private static DescriptorProto mapEntry(String name, FieldDescriptorProto.Builder value) {
    return messageType(name, field("key", 1, Type.TYPE_STRING), value).toBuilder()
        .setOptions(
            com.google.protobuf.DescriptorProtos.MessageOptions.newBuilder().setMapEntry(true))
        .build();
  }

  private void registerDecimalSchema(int id, String messages) {
    registry.addSchema(
        id,
        """
        syntax = "proto3";
        package common;
        import "google/type/date.proto";
        import "google/type/timeofday.proto";
        import "confluent/type/decimal.proto";
        """
            + messages,
        List.of(reference("confluent/type/decimal.proto", "confluent/type/decimal.proto", 1)));
    registry.addVersion(
        "confluent/type/decimal.proto",
        1,
        """
        syntax = "proto3";
        package confluent.type;
        message Decimal {
          bytes value = 1;
          uint32 precision = 2;
          int32 scale = 3;
        }
        """,
        List.of());
  }

  private String registeredName(String subject) {
    final String proto = registry.schemaForSubject(subject);
    final java.util.regex.Matcher matcher =
        java.util.regex.Pattern.compile("package ([\\w.]+);").matcher(proto);
    final java.util.regex.Matcher message =
        java.util.regex.Pattern.compile("message (\\w+)").matcher(proto);
    assertTrue(matcher.find() && message.find(), proto);
    return matcher.group(1) + "." + message.group(1);
  }

  @Test
  void fetchesSharedReferencesOnceAcrossSchemas() throws IOException {
    converter.configure(config(false), false);
    registry.addSchema(
        1,
        """
        syntax = "proto3";
        package common;
        import "imports/header.proto";
        message First { common.Header header = 1; }
        """,
        List.of(reference("imports/header.proto", "header/subject", 2)));
    registry.addSchema(
        2,
        """
        syntax = "proto3";
        package common;
        import "imports/header.proto";
        message Second { common.Header header = 1; }
        """,
        List.of(reference("imports/header.proto", "header/subject", 2)));
    registry.addVersion(
        "header/subject",
        2,
        """
        syntax = "proto3";
        package common;
        import "imports/detail.proto";
        message Header { Detail detail = 1; }
        """,
        List.of(reference("imports/detail.proto", "detail", 3)));
    registry.addVersion(
        "detail",
        3,
        """
        syntax = "proto3";
        package common;
        message Detail { string id = 1; }
        """,
        List.of());

    final FileDescriptor file =
        protoFile(
            "events.proto",
            "common",
            List.of(),
            messageType("First", field("header", 1, ".common.Header")),
            messageType("Second", field("header", 1, ".common.Header")),
            messageType("Header", field("detail", 1, ".common.Detail")),
            messageType("Detail", field("id", 1, Type.TYPE_STRING)));
    final Message header =
        dynamic(
            file.findMessageTypeByName("Header"),
            "detail",
            dynamic(file.findMessageTypeByName("Detail"), "id", "X"));
    for (int id = 1; id <= 2; id++) {
      final byte[] bytes =
          wire(
              id,
              List.of(0),
              dynamic(file.findMessageTypeByName(id == 1 ? "First" : "Second"), "header", header));
      final Struct decoded = (Struct) converter.toConnectData("events", bytes).value();
      assertEquals("X", decoded.getStruct("header").getStruct("detail").getString("id"));
    }
    assertEquals(
        List.of(
            "GET /schemas/ids/1",
            "GET /subjects/header%2Fsubject/versions/2",
            "GET /subjects/detail/versions/3",
            "GET /schemas/ids/2"),
        registry.requestPaths());
  }

  @Test
  void readsHeaderReferencesWithOneofAndUnusedMetadataImports() throws IOException {
    converter.configure(config(false), false);
    registry.addSchema(
        1,
        """
        syntax = "proto3";
        package example.events;
        import "proto/shared/header.proto";
        import "proto/shared/metadata.proto";
        import "proto/shared/rules.proto";
        import "google/protobuf/wrappers.proto";
        import "google/protobuf/timestamp.proto";
        option java_package = "org.example.events";
        option go_package = "example.org/schemas/events";
        message EventRecord {
          reserved 1001 to 1100;
          .google.protobuf.StringValue event_id = 1;
          .google.protobuf.Timestamp timestamp = 2;
          .example.shared.TraceHeader header = 1000;
        }
        """,
        List.of(
            reference("proto/shared/header.proto", "proto/shared/header.proto", 2),
            reference("proto/shared/metadata.proto", "proto/shared/metadata.proto", 1),
            reference("proto/shared/rules.proto", "proto/shared/rules.proto", 1)));
    registry.addVersion(
        "proto/shared/header.proto",
        2,
        """
        syntax = "proto3";
        package example.shared;
        import "google/protobuf/wrappers.proto";
        import "google/protobuf/timestamp.proto";
        import "proto/shared/sequence.proto";
        import "proto/shared/origin.proto";
        option go_package = "example.org/schemas/shared";
        message TraceHeader {
          .google.protobuf.StringValue trace_id = 2;
          .google.protobuf.Timestamp created_at = 4;
          .example.shared.Sequence sequence = 5;
          .example.shared.Origin origin = 6;
          oneof identity { string source = 1; }
        }
        message Envelope {
          reserved 1001 to 1100;
          .example.shared.TraceHeader header = 1000;
        }
        """,
        List.of(
            reference("proto/shared/sequence.proto", "proto/shared/sequence.proto", 1),
            reference("proto/shared/origin.proto", "proto/shared/origin.proto", 1)));
    registry.addVersion(
        "proto/shared/sequence.proto",
        1,
        """
        syntax = "proto3";
        package example.shared;
        option java_multiple_files = true;
        option go_package = "example.org/schemas/shared";
        message Sequence {
          bytes token = 1;
          uint32 index = 2;
          uint32 count = 3;
        }
        """,
        List.of());
    registry.addVersion(
        "proto/shared/origin.proto",
        1,
        """
        syntax = "proto3";
        package example.shared;
        import "google/protobuf/wrappers.proto";
        option java_multiple_files = true;
        option go_package = "example.org/schemas/shared";
        message Origin {
          .google.protobuf.Int32Value instance = 1;
          .google.protobuf.StringValue service = 2;
        }
        """,
        List.of());
    registry.addVersion(
        "proto/shared/metadata.proto",
        1,
        """
        syntax = "proto3";
        package example.metadata;
        import "google/protobuf/descriptor.proto";
        option java_package = "org.example.metadata";
        option java_outer_classname = "Metadata";
        message Attribute {}
        enum Category { UNKNOWN = 0; GENERAL = 1; }
        """,
        List.of());
    registry.addVersion(
        "proto/shared/rules.proto",
        1,
        """
        syntax = "proto3";
        package example.rules;
        import "google/protobuf/descriptor.proto";
        option java_package = "org.example.rules";
        message Rule {}
        """,
        List.of());

    final FileDescriptor file =
        protoFile(
            "events.proto",
            "example.shared",
            List.of(WrappersProto.getDescriptor()),
            messageType(
                "EventRecord",
                field("event_id", 1, ".google.protobuf.StringValue"),
                field("header", 1000, ".example.shared.TraceHeader")),
            messageType(
                "TraceHeader",
                field("source", 1, Type.TYPE_STRING),
                field("trace_id", 2, ".google.protobuf.StringValue"),
                field("sequence", 5, ".example.shared.Sequence"),
                field("origin", 6, ".example.shared.Origin")),
            messageType(
                "Sequence",
                field("token", 1, Type.TYPE_BYTES),
                field("index", 2, Type.TYPE_UINT32),
                field("count", 3, Type.TYPE_UINT32)),
            messageType("Origin", field("service", 2, ".google.protobuf.StringValue")));
    final byte[] bytes =
        wire(
            1,
            dynamic(
                file.findMessageTypeByName("EventRecord"),
                "event_id",
                StringValue.of("E"),
                "header",
                dynamic(
                    file.findMessageTypeByName("TraceHeader"),
                    "source",
                    "P",
                    "trace_id",
                    StringValue.of("A"),
                    "sequence",
                    dynamic(
                        file.findMessageTypeByName("Sequence"),
                        "token",
                        ByteString.copyFrom(new byte[] {127}),
                        "index",
                        2,
                        "count",
                        3),
                    "origin",
                    dynamic(
                        file.findMessageTypeByName("Origin"), "service", StringValue.of("B")))));
    final Struct event = (Struct) converter.toConnectData("events", bytes).value();
    assertEquals("E", event.getString("event_id"));
    final Struct header = event.getStruct("header");
    assertEquals("P", header.getString("source"));
    assertEquals("A", header.getString("trace_id"));
    assertEquals("B", header.getStruct("origin").getString("service"));
    final Struct sequence = header.getStruct("sequence");
    assertEquals(2, sequence.getInt32("index"));
    assertEquals(3, sequence.getInt32("count"));
    assertEquals(127, sequence.getBytes("token")[0]);
  }

  @Test
  void failsWhenReferenceIsMissingOrCyclic() throws IOException {
    converter.configure(config(false), false);
    registry.addSchema(
        1,
        "syntax = \"proto3\"; message Event {}",
        List.of(reference("missing.proto", "missing", 1)));
    final byte[] bytes = wire(1, Empty.getDefaultInstance());
    final RuntimeException missing =
        assertThrows(RuntimeException.class, () -> converter.toConnectData("events", bytes));
    assertTrue(
        missing.toString().contains("missing")
            || missing.getCause().toString().contains("missing"));

    registry.addVersion(
        "missing",
        1,
        "syntax = \"proto3\"; message Missing {}",
        List.of(reference("missing.proto", "missing", 1)));
    final RuntimeException cyclic =
        assertThrows(RuntimeException.class, () -> converter.toConnectData("events", bytes));
    assertTrue(
        cyclic.toString().contains("Circular")
            || cyclic.getCause().toString().contains("Circular"));
  }

  @Test
  void readsReferencesContainingCustomFieldOptions() throws IOException {
    converter.configure(config(false), false);
    registry.addSchema(
        1,
        """
        syntax = "proto3";
        package example;
        import "validation.proto";
        message Event {
          string name = 1 [(validation.required) = true];
        }
        """,
        List.of(reference("validation.proto", "validation", 1)));
    registry.addVersion(
        "validation",
        1,
        """
        syntax = "proto3";
        package validation;
        import "google/protobuf/descriptor.proto";
        extend google.protobuf.FieldOptions {
          bool required = 51001;
        }
        """,
        List.of());

    final byte[] bytes = wire(1, stringMessage("Event", "name", "Ada"));
    final Struct event = (Struct) converter.toConnectData("events", bytes).value();
    assertEquals("Ada", event.getString("name"));
  }

  private static Map<String, Object> reference(String name, String subject, int version) {
    return Map.of("name", name, "subject", subject, "version", version);
  }

  @Test
  void acceptsPrefixedBasicAuthConfiguration() {
    final Map<String, Object> configs = new HashMap<>();
    configs.put("key.converter." + ConverterConfig.SCHEMA_REGISTRY_URL, registry.url());
    configs.put("key.converter." + ConverterConfig.BASIC_AUTH_CREDENTIALS_SOURCE, "USER_INFO");
    configs.put("key.converter." + ConverterConfig.BASIC_AUTH_USER_INFO, "alice:secret");
    converter.configure(configs, true);

    final Schema schema =
        SchemaBuilder.struct().name("com.example.Key").field("id", Schema.STRING_SCHEMA).build();
    final byte[] bytes =
        converter.fromConnectData("users", schema, new Struct(schema).put("id", "k1"));

    assertNotNull(bytes);
    assertEquals(
        "Basic "
            + Base64.getEncoder().encodeToString("alice:secret".getBytes(StandardCharsets.UTF_8)),
        registry.lastAuthorization());
    assertEquals(List.of("POST /subjects/users-key/versions"), registry.requestPaths());
  }

  @Test
  void looksUpSchemaWhenAutoRegistrationIsDisabled() {
    final Map<String, Object> configs = config(false);
    configs.put(ConverterConfig.AUTO_REGISTER_SCHEMAS, "false");
    converter.configure(configs, false);
    // Pre-register the schema that the converter registers for this Connect schema.
    registry.preRegister("users-value", "com.example.User", "name");

    final Schema schema =
        SchemaBuilder.struct().name("com.example.User").field("name", Schema.STRING_SCHEMA).build();
    final byte[] bytes =
        converter.fromConnectData("users", schema, new Struct(schema).put("name", "Ada"));

    assertNotNull(bytes);
    assertEquals(List.of("POST /subjects/users-value"), registry.requestPaths());
  }

  @Test
  void handlesTombstonesAndRejectsBadMagicByte() {
    converter.configure(config(false), false);

    assertNull(converter.fromConnectData("users", Schema.STRING_SCHEMA, null));
    assertEquals(SchemaAndValue.NULL, converter.toConnectData("users", null));
    assertEquals(SchemaAndValue.NULL, converter.toConnectData("users", new byte[0]));

    assertThrows(
        RuntimeException.class, () -> converter.toConnectData("users", new byte[] {1, 0, 0, 0, 1}));
  }

  @Test
  void roundTripsNestedMessageIndexes() throws Exception {
    final DescriptorProto.Builder outer = DescriptorProto.newBuilder().setName("Outer");
    final DescriptorProto.Builder inner = DescriptorProto.newBuilder().setName("Inner");
    inner.addField(
        FieldDescriptorProto.newBuilder()
            .setName("value")
            .setNumber(1)
            .setType(FieldDescriptorProto.Type.TYPE_STRING)
            .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL));
    outer.addNestedType(inner);
    final FileDescriptorProto file =
        FileDescriptorProto.newBuilder()
            .setName("nested.proto")
            .setPackage("com.example")
            .setSyntax("proto3")
            .addMessageType(outer)
            .build();
    final FileDescriptor fileDescriptor = FileDescriptor.buildFrom(file, new FileDescriptor[0]);
    final Descriptor nested =
        fileDescriptor.findMessageTypeByName("Outer").findNestedTypeByName("Inner");

    final List<Integer> indexes = MessageIndexes.fromDescriptor(nested);
    assertEquals(List.of(0, 0), indexes);

    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    MessageIndexes.write(indexes, out);
    assertEquals(indexes, MessageIndexes.read(new ByteArrayInputStream(out.toByteArray())));
    assertEquals(nested, MessageIndexes.select(fileDescriptor, indexes));
  }

  @Test
  void resolvesTheSchemaOncePerTopicAndMessageDescriptor() throws Exception {
    final ConverterConfig config = ConverterConfig.of(config(false), false);
    final AtomicInteger resolutions = new AtomicInteger();
    final KarapaceSchemaResolver real =
        new KarapaceSchemaResolver(
            new KarapaceRegistryClient(config),
            config.autoRegisterSchemas(),
            config.subjectNameStrategy());
    final SchemaResolver<ProtobufSchema, Message> counting =
        new SchemaResolver<>() {
          @Override
          public void configure(
              Map<String, ?> configs, SchemaParser<ProtobufSchema, Message> schemaMapper) {
            real.configure(configs, schemaMapper);
          }

          @Override
          public void setClientFacade(RegistryClientFacade clientFacade) {
            real.setClientFacade(clientFacade);
          }

          @Override
          public void setArtifactResolverStrategy(
              ArtifactReferenceResolverStrategy<ProtobufSchema, Message> strategy) {
            real.setArtifactResolverStrategy(strategy);
          }

          @Override
          public SchemaParser<ProtobufSchema, Message> getSchemaParser() {
            return real.getSchemaParser();
          }

          @Override
          public SchemaLookupResult<ProtobufSchema> resolveSchema(Record<Message> data) {
            resolutions.incrementAndGet();
            return real.resolveSchema(data);
          }

          @Override
          public SchemaLookupResult<ProtobufSchema> resolveSchemaByArtifactReference(
              ArtifactReference reference) {
            return real.resolveSchemaByArtifactReference(reference);
          }

          @Override
          public void reset() {
            real.reset();
          }

          @Override
          public void close() throws IOException {
            real.close();
          }
        };
    final KafkaSerializer<ProtobufSchema, Message> serializer =
        KarapaceProtobufSerde.serializer(counting);
    serializer.configure(new HashMap<>(config.serdeConfigs()), false);

    try {
      final ProtobufData protobufData = new ProtobufData();
      final Schema first = StandardSchemaNaming.canonicalSchema(userSchema("com.example.First"));
      final Schema second = StandardSchemaNaming.canonicalSchema(userSchema("com.example.Second"));
      final Message firstMessage =
          protobufData.fromConnectData(first, new Struct(first).put("name", "Ada"));
      final Message secondMessage =
          protobufData.fromConnectData(second, new Struct(second).put("name", "Ada"));
      assertSame(
          firstMessage.getDescriptorForType(),
          protobufData
              .fromConnectData(first, new Struct(first).put("name", "Bob"))
              .getDescriptorForType());

      final byte[] firstBytes = serializer.serialize("users", firstMessage);
      assertEquals(1, resolutions.get());
      for (int i = 0; i < 10; i++) {
        assertArrayEquals(firstBytes, serializer.serialize("users", firstMessage));
      }
      assertEquals(1, resolutions.get(), "same topic and descriptor must hit the cache");

      final byte[] secondBytes = serializer.serialize("users", secondMessage);
      assertEquals(2, resolutions.get(), "another descriptor must not reuse the first schema");
      assertEquals(1, ByteBuffer.wrap(firstBytes, 1, 4).getInt());
      assertEquals(2, ByteBuffer.wrap(secondBytes, 1, 4).getInt());
      assertArrayEquals(secondBytes, serializer.serialize("users", secondMessage));
      assertEquals(2, resolutions.get());

      serializer.serialize("orders", firstMessage);
      assertEquals(3, resolutions.get(), "another topic resolves its own subject");
      assertEquals(
          List.of(
              "POST /subjects/users-value/versions",
              "POST /subjects/users-value/versions",
              "POST /subjects/orders-value/versions"),
          registry.requestPaths());
    } finally {
      serializer.close();
    }
  }

  private static Schema userSchema(String name) {
    return SchemaBuilder.struct().name(name).field("name", Schema.STRING_SCHEMA).build();
  }

  @Test
  void requiresSchemaRegistryUrl() {
    final RuntimeException error =
        assertThrows(RuntimeException.class, () -> converter.configure(Map.of(), false));
    assertTrue(error.getMessage().contains(ConverterConfig.SCHEMA_REGISTRY_URL));
  }

  private static byte[] wire(int id, Message message) throws IOException {
    return wire(id, MessageIndexes.fromDescriptor(message.getDescriptorForType()), message);
  }

  private static byte[] wire(int id, List<Integer> indexes, Message message) throws IOException {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(0);
    out.write(ByteBuffer.allocate(Integer.BYTES).putInt(id).array());
    MessageIndexes.write(indexes, out);
    message.writeTo(out);
    return out.toByteArray();
  }

  private static Message stringMessage(String messageName, String fieldName, String value) {
    final FileDescriptor file =
        protoFile(
            messageName + ".proto",
            "example",
            List.of(),
            messageType(messageName, field(fieldName, 1, Type.TYPE_STRING)));
    return dynamic(file.findMessageTypeByName(messageName), fieldName, value);
  }

  private static FileDescriptor protoFile(
      String name,
      String protoPackage,
      List<FileDescriptor> dependencies,
      DescriptorProto... types) {
    final FileDescriptorProto.Builder file =
        FileDescriptorProto.newBuilder().setName(name).setPackage(protoPackage).setSyntax("proto3");
    dependencies.forEach(dependency -> file.addDependency(dependency.getName()));
    for (DescriptorProto type : types) {
      file.addMessageType(type);
    }
    try {
      return FileDescriptor.buildFrom(file.build(), dependencies.toArray(FileDescriptor[]::new));
    } catch (DescriptorValidationException e) {
      throw new IllegalStateException(e);
    }
  }

  private static DescriptorProto messageType(String name, FieldDescriptorProto.Builder... fields) {
    final DescriptorProto.Builder type = DescriptorProto.newBuilder().setName(name);
    for (FieldDescriptorProto.Builder field : fields) {
      type.addField(field);
    }
    return type.build();
  }

  private static FieldDescriptorProto.Builder field(String name, int number, Type type) {
    return FieldDescriptorProto.newBuilder()
        .setName(name)
        .setNumber(number)
        .setType(type)
        .setLabel(Label.LABEL_OPTIONAL);
  }

  private static FieldDescriptorProto.Builder field(String name, int number, String messageType) {
    return field(name, number, Type.TYPE_MESSAGE).setTypeName(messageType);
  }

  private static Message dynamic(Descriptor descriptor, Object... fieldsAndValues) {
    final DynamicMessage.Builder message = DynamicMessage.newBuilder(descriptor);
    for (int i = 0; i < fieldsAndValues.length; i += 2) {
      message.setField(
          descriptor.findFieldByName((String) fieldsAndValues[i]), fieldsAndValues[i + 1]);
    }
    return message.build();
  }

  private Map<String, Object> config(boolean isKey) {
    final Map<String, Object> configs = new HashMap<>();
    configs.put(ConverterConfig.SCHEMA_REGISTRY_URL, registry.url());
    return configs;
  }

  /** Minimal in-JVM implementation of the Karapace Schema Registry endpoints we use. */
  private static final class MockSchemaRegistry implements AutoCloseable {

    private final MockWebServer server = new MockWebServer();
    private final AtomicInteger nextId = new AtomicInteger(1);
    private final Map<String, Integer> ids = new ConcurrentHashMap<>();
    private final Map<Integer, String> schemas = new ConcurrentHashMap<>();
    private final Map<Integer, List<Map<String, Object>>> referencesById =
        new ConcurrentHashMap<>();
    private final Map<String, Map<String, Object>> versions = new ConcurrentHashMap<>();
    private final Map<String, String> schemasBySubject = new ConcurrentHashMap<>();
    private final List<String> requestPaths = new CopyOnWriteArrayList<>();
    private volatile String lastAuthorization;

    private MockSchemaRegistry() throws IOException {
      server.setDispatcher(new RegistryDispatcher());
      server.start();
    }

    private String url() {
      return server.url("/").toString();
    }

    private final class RegistryDispatcher extends Dispatcher {
      @Override
      public MockResponse dispatch(RecordedRequest request) {
        record(request);
        try {
          final String path = request.getRequestUrl().encodedPath();
          if (path.startsWith("/subjects/")) {
            return handleSubjects(request, path);
          }
          if (path.startsWith("/schemas/ids/")) {
            return handleSchemaById(path);
          }
          return json(404, Map.of("error_code", 404, "message", "Not found"));
        } catch (Exception e) {
          return json(500, Map.of("error_code", 500, "message", String.valueOf(e.getMessage())));
        }
      }
    }

    private MockResponse handleSubjects(RecordedRequest request, String path) throws IOException {
      final String[] parts = path.split("/");
      // /subjects/{subject}/versions or /subjects/{subject}
      final String subject = URLDecoder.decode(parts[2], StandardCharsets.UTF_8);
      if ("GET".equals(request.getMethod()) && parts.length == 5) {
        final Map<String, Object> version = versions.get(subject + '\u0000' + parts[4]);
        return version == null
            ? json(404, Map.of("error_code", 40402, "message", "Version not found"))
            : json(200, version);
      }
      final boolean register = parts.length > 3 && "versions".equals(parts[3]);
      final JsonNode body = JSON.readTree(request.getBody().readUtf8());
      final String schema = body.path("schema").asText();
      final String schemaType = body.path("schemaType").asText();
      if (!"PROTOBUF".equals(schemaType)) {
        throw new IllegalArgumentException("schemaType must be PROTOBUF, got " + schemaType);
      }

      final String mapKey = subject + '\u0000' + schema;
      final int id =
          ids.computeIfAbsent(
              mapKey,
              key -> {
                final int newId = nextId.getAndIncrement();
                schemas.put(newId, schema);
                return newId;
              });
      schemasBySubject.put(subject, schema);
      if (register) {
        return json(200, Map.of("id", id));
      }
      return json(
          200,
          Map.of(
              "subject", subject,
              "version", 1,
              "id", id,
              "schemaType", "PROTOBUF",
              "schema", schema));
    }

    private MockResponse handleSchemaById(String path) throws IOException {
      final int id = Integer.parseInt(path.substring(path.lastIndexOf('/') + 1));
      final String schema = schemas.get(id);
      if (schema == null) {
        return json(404, Map.of("error_code", 40403, "message", "Schema not found"));
      }
      return json(
          200,
          Map.of(
              "schemaType",
              "PROTOBUF",
              "schema",
              schema,
              "references",
              referencesById.getOrDefault(id, List.of())));
    }

    private void addSchema(int id, String schema, List<Map<String, Object>> references) {
      schemas.put(id, schema);
      referencesById.put(id, references);
    }

    private void addVersion(
        String subject, int version, String schema, List<Map<String, Object>> references) {
      versions.put(
          subject + '\u0000' + version,
          Map.of(
              "subject",
              subject,
              "version",
              version,
              "id",
              version,
              "schemaType",
              "PROTOBUF",
              "schema",
              schema,
              "references",
              references));
    }

    private void record(RecordedRequest request) {
      requestPaths.add(request.getMethod() + " " + request.getRequestUrl().encodedPath());
      lastAuthorization = request.getHeader("Authorization");
    }

    private MockResponse json(int status, Object body) {
      try {
        return new MockResponse()
            .setResponseCode(status)
            .setHeader("Content-Type", "application/json")
            .setBody(JSON.writeValueAsString(body));
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    }

    /**
     * Adds a schema whose generated .proto text matches what the converter registers for the given
     * Connect schema. Uses the same conversion path to avoid hard-coding descriptor output.
     */
    private void preRegister(String subject, String connectName, String firstField) {
      final Schema schema =
          SchemaBuilder.struct().name(connectName).field(firstField, Schema.STRING_SCHEMA).build();
      final Schema canonical = StandardSchemaNaming.canonicalSchema(schema);
      final Message message =
          new ProtobufData().fromConnectData(canonical, new Struct(canonical).put(firstField, "x"));
      final FileDescriptor descriptor = message.getDescriptorForType().getFile();
      final ParsedSchema<ProtobufSchema> parsed =
          new ParsedSchemaImpl<ProtobufSchema>()
              .setParsedSchema(
                  new ProtobufSchema(
                      descriptor,
                      new ProtobufSchemaParser<Message>().toProtoFileElement(descriptor)))
              .setRawSchema(new byte[0]);
      final String schemaText =
          new String(StandardSchemaNaming.normalize(parsed).getRawSchema(), StandardCharsets.UTF_8);
      final int id = nextId.getAndIncrement();
      ids.put(subject + '\u0000' + schemaText, id);
      schemas.put(id, schemaText);
    }

    private List<String> requestPaths() {
      return requestPaths;
    }

    private String schemaForSubject(String subject) {
      return schemasBySubject.get(subject);
    }

    private String lastAuthorization() {
      return lastAuthorization;
    }

    @Override
    public void close() {
      try {
        server.close();
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
  }
}

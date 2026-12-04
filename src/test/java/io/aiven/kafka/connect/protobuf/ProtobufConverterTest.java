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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Message;
import io.apicurio.registry.resolver.ParsedSchema;
import io.apicurio.registry.resolver.ParsedSchemaImpl;
import io.apicurio.registry.serde.protobuf.ProtobufSchemaParser;
import io.apicurio.registry.utils.converter.protobuf.ProtobufData;
import io.apicurio.registry.utils.protobuf.schema.ProtobufSchema;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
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
  void readsKarapacePayloadWithOmittedMessageIndexes() {
    converter.configure(config(false), false);
    registry.preRegister("users-value", "com.example.User", "name");

    // The Protobuf wire format used by Karapace permits an empty message-indexes array,
    // meaning "first top-level message".
    final byte[] bytes = {0, 0, 0, 0, 1, 0, 0x0a, 0x03, 0x41, 0x64, 0x61};

    final SchemaAndValue decoded = converter.toConnectData("users", bytes);
    final Schema schema =
        SchemaBuilder.struct().name("com.example.User").field("name", Schema.STRING_SCHEMA).build();
    assertEquals(schema, decoded.schema());
    assertEquals("Ada", ((Struct) decoded.value()).getString("name"));
    assertEquals(List.of("GET /schemas/ids/1"), registry.requestPaths());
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
  void requiresSchemaRegistryUrl() {
    final RuntimeException error =
        assertThrows(RuntimeException.class, () -> converter.configure(Map.of(), false));
    assertTrue(error.getMessage().contains(ConverterConfig.SCHEMA_REGISTRY_URL));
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
      return json(200, Map.of("schemaType", "PROTOBUF", "schema", schema));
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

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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.aiven.commons.kafka.testkit.SchemaRegistryContainer;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.Map;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.containers.Network;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

class KarapaceIntegrationIT {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final HttpClient HTTP = HttpClient.newHttpClient();
  private static Network network;
  private static KafkaContainer kafka;
  private static SchemaRegistryContainer registry;

  @BeforeAll
  static void startKafkaAndRegistry() {
    network = Network.newNetwork();
    kafka =
        new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.2"))
            .withNetwork(network)
            .withNetworkAliases("kafka")
            .withListener("kafka:19092");
    kafka.start();
    registry =
        new SchemaRegistryContainer("kafka:19092").withNetwork(network).withAccessToHost(false);
    registry.start();
  }

  @AfterAll
  static void stopKafkaAndRegistry() {
    try {
      if (registry != null) {
        registry.stop();
      }
    } finally {
      try {
        if (kafka != null) {
          kafka.stop();
        }
      } finally {
        if (network != null) {
          network.close();
        }
      }
    }
  }

  @ParameterizedTest
  @CsvSource({
    "false, TopicNameStrategy, users-value",
    "false, RecordNameStrategy, com.example.User",
    "false, TopicRecordNameStrategy, users-com.example.User",
    "true, TopicNameStrategy, users-key"
  })
  void registersAndLooksUpSchemas(boolean isKey, String strategy, String subject) throws Exception {
    final Schema schema =
        SchemaBuilder.struct().name("com.example.User").field("name", Schema.STRING_SCHEMA).build();
    final Struct value = new Struct(schema).put("name", "Ada");
    final Map<String, Object> registrationConfig =
        Map.of(
            ConverterConfig.SCHEMA_REGISTRY_URL,
            registry.getSchemaRegistryUrl(),
            isKey
                ? ConverterConfig.KEY_SUBJECT_NAME_STRATEGY
                : ConverterConfig.VALUE_SUBJECT_NAME_STRATEGY,
            strategy);

    final byte[] registered;
    try (var converter = new ProtobufConverter()) {
      converter.configure(registrationConfig, isKey);
      registered = converter.fromConnectData("users", schema, value);
    }

    final JsonNode registrySchema = registryGet("/subjects/" + subject + "/versions/latest");
    assertEquals("PROTOBUF", registrySchema.path("schemaType").asText());
    assertTrue(registrySchema.path("schema").asText().contains("message User"));
    final int schemaId = ByteBuffer.wrap(registered, 1, 4).getInt();
    assertEquals(schemaId, registrySchema.path("id").asInt());

    final Map<String, Object> lookupConfig =
        Map.of(
            ConverterConfig.SCHEMA_REGISTRY_URL,
            registry.getSchemaRegistryUrl(),
            isKey
                ? ConverterConfig.KEY_SUBJECT_NAME_STRATEGY
                : ConverterConfig.VALUE_SUBJECT_NAME_STRATEGY,
            strategy,
            ConverterConfig.AUTO_REGISTER_SCHEMAS,
            false);
    try (var converter = new ProtobufConverter()) {
      converter.configure(lookupConfig, isKey);
      final byte[] lookedUp = converter.fromConnectData("users", schema, value);
      assertEquals(schemaId, ByteBuffer.wrap(lookedUp, 1, 4).getInt());
      final SchemaAndValue decoded = converter.toConnectData("users", lookedUp);
      assertEquals(schema, decoded.schema());
      assertEquals("Ada", ((Struct) decoded.value()).getString("name"));
    }
    assertEquals(1, registryGet("/subjects/" + subject + "/versions").size());
  }

  @Test
  void rejectsUnregisteredSchemaWhenAutoRegistrationIsDisabled() throws Exception {
    final Schema schema =
        SchemaBuilder.struct()
            .name("com.example.Missing")
            .field("name", Schema.STRING_SCHEMA)
            .build();
    try (var converter = new ProtobufConverter()) {
      converter.configure(
          Map.of(
              ConverterConfig.SCHEMA_REGISTRY_URL,
              registry.getSchemaRegistryUrl(),
              ConverterConfig.AUTO_REGISTER_SCHEMAS,
              false),
          false);
      final ConnectException error =
          assertThrows(
              ConnectException.class,
              () ->
                  converter.fromConnectData(
                      "unregistered", schema, new Struct(schema).put("name", "Ada")));
      assertTrue(error.getMessage().contains("auto.register.schemas=false"));
    }
    final HttpResponse<String> response = registryRequest("/subjects/unregistered-value/versions");
    assertEquals(404, response.statusCode(), response.body());
  }

  private static JsonNode registryGet(String path) throws Exception {
    final HttpResponse<String> response = registryRequest(path);
    assertEquals(200, response.statusCode(), response.body());
    return JSON.readTree(response.body());
  }

  private static HttpResponse<String> registryRequest(String path) throws Exception {
    final HttpRequest request =
        HttpRequest.newBuilder(URI.create(registry.getSchemaRegistryUrl() + path)).GET().build();
    return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
  }
}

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

import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaString;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.io.Closeable;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import org.apache.kafka.connect.errors.ConnectException;

/**
 * Thin adapter over Confluent's Apache-2.0 REST client for the Karapace Schema Registry API.
 *
 * <p>Registers and looks up schemas, and fetches schemas by global id or subject and version.
 */
final class KarapaceRegistryClient implements Closeable {

  private static final String SCHEMA_TYPE = "PROTOBUF";

  private final RestService restService;

  KarapaceRegistryClient(ConverterConfig config) {
    final List<String> urls =
        Arrays.stream(config.schemaRegistryUrl().split(","))
            .map(String::trim)
            .filter(url -> !url.isEmpty())
            .toList();
    if (urls.isEmpty()) {
      throw new ConnectException("schema.registry.url must contain at least one URL");
    }
    this.restService = new RestService(urls);
    this.restService.configure(config.clientConfigs());
  }

  int register(String subject, String schema) {
    try {
      return restService.registerSchema(schema, SCHEMA_TYPE, List.of(), subject).getId();
    } catch (IOException | RestClientException e) {
      throw new ConnectException(
          "Failed to register Protobuf schema under subject '" + subject + "': " + e.getMessage(),
          e);
    }
  }

  int lookup(String subject, String schema) {
    try {
      final Schema result =
          restService.lookUpSubjectVersion(schema, SCHEMA_TYPE, List.of(), subject, false, false);
      return result.getId();
    } catch (IOException | RestClientException e) {
      throw new ConnectException(
          "Failed to look up Protobuf schema under subject '"
              + subject
              + "' (auto.register.schemas=false): "
              + e.getMessage(),
          e);
    }
  }

  SchemaString getSchemaById(int id) {
    try {
      final SchemaString schema = restService.getId(id);
      final String schemaType = schema.getSchemaType();
      if (schemaType != null && !SCHEMA_TYPE.equalsIgnoreCase(schemaType)) {
        throw new ConnectException(
            "Schema " + id + " has type '" + schemaType + "', expected 'PROTOBUF'");
      }
      return schema;
    } catch (IOException | RestClientException e) {
      throw new ConnectException("Failed to fetch schema " + id + ": " + e.getMessage(), e);
    }
  }

  Schema getSchemaByVersion(String subject, int version) {
    try {
      final Schema schema = restService.getVersion(subject, version);
      final String schemaType = schema.getSchemaType();
      if (schemaType != null && !SCHEMA_TYPE.equalsIgnoreCase(schemaType)) {
        throw new ConnectException(
            "Schema '"
                + subject
                + "' version "
                + version
                + " has type '"
                + schemaType
                + "', expected 'PROTOBUF'");
      }
      return schema;
    } catch (IOException | RestClientException e) {
      throw new ConnectException(
          "Failed to fetch schema '" + subject + "' version " + version + ": " + e.getMessage(), e);
    }
  }

  @Override
  public void close() {
    try {
      restService.close();
    } catch (IOException e) {
      throw new ConnectException("Failed to close schema registry client", e);
    }
  }
}

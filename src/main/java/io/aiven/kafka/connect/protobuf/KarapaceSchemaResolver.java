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
 *
 * Design informed by Apicurio Registry 3.3.6 (Apache-2.0); see NOTICE.
 */
package io.aiven.kafka.connect.protobuf;

import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Message;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.ProtoParser;
import com.squareup.wire.schema.internal.parser.TypeElement;
import io.apicurio.registry.resolver.ParsedSchema;
import io.apicurio.registry.resolver.ParsedSchemaImpl;
import io.apicurio.registry.resolver.SchemaLookupResult;
import io.apicurio.registry.resolver.SchemaParser;
import io.apicurio.registry.resolver.SchemaResolver;
import io.apicurio.registry.resolver.client.RegistryClientFacade;
import io.apicurio.registry.resolver.data.Record;
import io.apicurio.registry.resolver.strategy.ArtifactReference;
import io.apicurio.registry.resolver.strategy.ArtifactReferenceResolverStrategy;
import io.apicurio.registry.serde.data.SerdeMetadata;
import io.apicurio.registry.serde.protobuf.ProtobufSchemaParser;
import io.apicurio.registry.utils.protobuf.schema.FileDescriptorUtils;
import io.apicurio.registry.utils.protobuf.schema.ProtoContent;
import io.apicurio.registry.utils.protobuf.schema.ProtobufSchema;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaString;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.connect.errors.ConnectException;

/**
 * Apicurio {@link SchemaResolver} backed by the Karapace Schema Registry API.
 *
 * <p>On writes the schema is derived from the Protobuf message produced from the Connect schema,
 * then registered (or looked up) under a subject chosen by the configured {@link
 * SubjectNameStrategy}. On reads the global id embedded in the payload is used to fetch the schema.
 * Apicurio's serde classes only see a normal {@link SchemaLookupResult}, so no Apicurio registry
 * client is involved.
 */
final class KarapaceSchemaResolver implements SchemaResolver<ProtobufSchema, Message> {

  private final KarapaceRegistryClient client;
  private final boolean autoRegister;
  private final SubjectNameStrategy subjectNameStrategy;
  private final Map<String, SchemaLookupResult<ProtobufSchema>> bySubjectAndSchema =
      new ConcurrentHashMap<>();
  private final Map<Long, SchemaLookupResult<ProtobufSchema>> byId = new ConcurrentHashMap<>();
  private final Map<String, Schema> referencedSchemas = new ConcurrentHashMap<>();
  private final AtomicBoolean closed = new AtomicBoolean();

  private volatile SchemaParser<ProtobufSchema, Message> schemaParser =
      new ProtobufSchemaParser<>();

  KarapaceSchemaResolver(
      KarapaceRegistryClient client,
      boolean autoRegister,
      SubjectNameStrategy subjectNameStrategy) {
    this.client = client;
    this.autoRegister = autoRegister;
    this.subjectNameStrategy = subjectNameStrategy;
  }

  @Override
  public void configure(
      Map<String, ?> configs, SchemaParser<ProtobufSchema, Message> schemaMapper) {
    if (schemaMapper != null) {
      this.schemaParser = schemaMapper;
    }
  }

  @Override
  public void setClientFacade(RegistryClientFacade clientFacade) {
    // Not used: this resolver talks to the Karapace Schema Registry API directly.
  }

  @Override
  public RegistryClientFacade getClientFacade() {
    return null;
  }

  /**
   * This method does nothing, since subject naming is handled by the configured
   * SubjectNameStrategy.
   *
   * @param artifactResolverStrategy
   */
  @Override
  public void setArtifactResolverStrategy(
      ArtifactReferenceResolverStrategy<ProtobufSchema, Message> artifactResolverStrategy) {}

  @Override
  public SchemaParser<ProtobufSchema, Message> getSchemaParser() {
    return schemaParser;
  }

  @Override
  public SchemaLookupResult<ProtobufSchema> resolveSchema(Record<Message> data) {
    if (!(data.metadata() instanceof SerdeMetadata metadata)) {
      throw new ConnectException("Karapace Protobuf converter requires Kafka record metadata");
    }

    final ParsedSchema<ProtobufSchema> sourceSchema = schemaParser.getSchemaFromData(data);
    final String recordName = StandardSchemaNaming.recordName(sourceSchema);
    final ParsedSchema<ProtobufSchema> parsedSchema = StandardSchemaNaming.normalize(sourceSchema);
    final byte[] rawSchema = parsedSchema.getRawSchema();
    if (rawSchema == null) {
      throw new ConnectException("Could not derive a Protobuf schema from the Connect record");
    }
    final String schemaText = new String(rawSchema, StandardCharsets.UTF_8);
    final String subject =
        subjectNameStrategy.subject(metadata.getTopic(), metadata.isKey(), recordName);
    final String cacheKey = subject + '\u0000' + schemaText;

    return bySubjectAndSchema.computeIfAbsent(
        cacheKey,
        key -> {
          final int id =
              autoRegister
                  ? client.register(subject, schemaText)
                  : client.lookup(subject, schemaText);
          return result(parsedSchema, id, subject);
        });
  }

  @Override
  public SchemaLookupResult<ProtobufSchema> resolveSchemaByArtifactReference(
      ArtifactReference reference) {
    final Long idValue = reference != null ? reference.getGlobalId() : null;
    if (idValue == null) {
      throw new ConnectException("Record does not contain a Protobuf schema id");
    }
    final long id = idValue;
    final SchemaLookupResult<ProtobufSchema> cached = byId.get(id);
    if (cached != null) {
      return cached;
    }

    final SchemaString schema = client.getSchemaById((int) id);
    final String schemaText = schema.getSchemaString();
    if (schemaText == null) {
      throw new ConnectException("Schema " + id + " has no content");
    }
    final ParsedSchema<ProtobufSchema> parsedSchema =
        parseSchemaText(schemaText, schema.getReferences());
    final SchemaLookupResult<ProtobufSchema> result = result(parsedSchema, id, null);
    byId.put(id, result);
    return result;
  }

  @Override
  public void reset() {
    bySubjectAndSchema.clear();
    byId.clear();
    referencedSchemas.clear();
  }

  @Override
  public void close() throws IOException {
    if (closed.compareAndSet(false, true)) {
      client.close();
    }
  }

  /**
   * Build a descriptor directly from the textual schema.
   *
   * <p>Apicurio's default parser uses a faster descriptor builder that drops the proto3 {@code
   * optional} label. Building the descriptor from the parsed {@code .proto} keeps that information,
   * which is needed to reconstruct optional Connect fields.
   */
  private ParsedSchema<ProtobufSchema> parseSchemaText(
      String schemaText, List<SchemaReference> references) {
    final byte[] rawSchema = schemaText.getBytes(StandardCharsets.UTF_8);
    if (references != null && !references.isEmpty()) {
      final Map<String, ReferencedSchema> schemas = new HashMap<>();
      collectReferences(references, schemas, new HashSet<>());
      final Map<String, FileDescriptor> descriptors = new HashMap<>();
      String rootName = "default.proto";
      while (schemas.containsKey(rootName)) {
        rootName = "_" + rootName;
      }
      final ProtoFileElement element = SchemaTextAdapter.adapt(parseProto(rootName, schemaText));
      final FileDescriptor descriptor =
          buildDescriptor(rootName, element, references, schemas, descriptors);
      return new ParsedSchemaImpl<ProtobufSchema>()
          .setParsedSchema(new ProtobufSchema(descriptor, element))
          .setRawSchema(rawSchema);
    }
    try {
      final ProtoFileElement fileElement =
          SchemaTextAdapter.adapt(
              ProtoParser.Companion.parse(FileDescriptorUtils.DEFAULT_LOCATION, schemaText));
      final FileDescriptor fileDescriptor =
          buildDescriptor("default.proto", fileElement, List.of(), Map.of(), new HashMap<>());
      return new ParsedSchemaImpl<ProtobufSchema>()
          .setParsedSchema(new ProtobufSchema(fileDescriptor, fileElement))
          .setRawSchema(rawSchema);
    } catch (Exception e) {
      return new ParsedSchemaImpl<ProtobufSchema>()
          .setParsedSchema(schemaParser.parseSchema(rawSchema, Map.of()))
          .setRawSchema(rawSchema);
    }
  }

  private void collectReferences(
      List<SchemaReference> references,
      Map<String, ReferencedSchema> schemas,
      Set<String> visiting) {
    if (references == null) {
      return;
    }
    for (SchemaReference reference : references) {
      final String name = reference.getName();
      final String subject = reference.getSubject();
      final Integer version = reference.getVersion();
      if (name == null
          || name.isEmpty()
          || subject == null
          || subject.isEmpty()
          || version == null
          || version < 1) {
        throw new ConnectException("Invalid Protobuf schema reference: " + reference);
      }
      final String key = subject + '\u0000' + version;
      if (visiting.contains(key)) {
        throw new ConnectException(
            "Circular Protobuf schema reference to '" + subject + "' version " + version);
      }
      final ReferencedSchema existing = schemas.get(name);
      if (existing != null) {
        if (!existing.subject().equals(subject) || existing.version() != version) {
          throw new ConnectException(
              "Conflicting Protobuf schema references for import '" + name + "'");
        }
        continue;
      }
      final Schema schema =
          referencedSchemas.computeIfAbsent(key, k -> client.getSchemaByVersion(subject, version));
      if (schema.getSchema() == null) {
        throw new ConnectException(
            "Schema '" + subject + "' version " + version + " has no content");
      }
      final ProtoFileElement element = parseProto(name, schema.getSchema());
      schemas.put(
          name,
          new ReferencedSchema(
              subject, version, element, element.toSchema(), schema.getReferences()));
      visiting.add(key);
      collectReferences(schema.getReferences(), schemas, visiting);
      visiting.remove(key);
    }
  }

  private static ProtoFileElement parseProto(String name, String text) {
    try {
      return ProtoParser.Companion.parse(FileDescriptorUtils.DEFAULT_LOCATION, text);
    } catch (Exception e) {
      throw new ConnectException(
          "Failed to parse Protobuf schema '" + name + "': " + e.getMessage(), e);
    }
  }

  private FileDescriptor buildDescriptor(
      String name,
      ProtoFileElement element,
      List<SchemaReference> references,
      Map<String, ReferencedSchema> schemas,
      Map<String, FileDescriptor> descriptors) {
    final FileDescriptor cached = descriptors.get(name);
    if (cached != null) {
      return cached;
    }
    final Map<String, String> definitions = new HashMap<>();
    final Map<String, String> canonicalNames = new HashMap<>();
    collectDefinitions(references, schemas, definitions, canonicalNames);
    final Map<String, FileDescriptor> dependencies = new HashMap<>();
    for (FileDescriptor dependency : FileDescriptorUtils.baseDependencies()) {
      dependencies.put(dependency.getName(), dependency);
    }
    dependencies.put(DescriptorProtos.getDescriptor().getName(), DescriptorProtos.getDescriptor());
    if (references != null) {
      for (SchemaReference reference : references) {
        final ReferencedSchema dependency = schemas.get(reference.getName());
        dependencies.put(
            reference.getName(),
            buildDescriptor(
                reference.getName(),
                dependency.element(),
                dependency.references(),
                schemas,
                descriptors));
      }
    }
    try {
      final DescriptorProtos.FileDescriptorProto.Builder proto =
          FileDescriptorUtils.toFileDescriptorProto(
              element.toSchema(), name, Optional.ofNullable(element.getPackageName()), definitions)
              .toBuilder();
      // The utility includes other files' top-level types when they share this package.
      final Set<String> declaredTypes = new HashSet<>();
      for (TypeElement type : element.getTypes()) {
        declaredTypes.add(type.getName());
      }
      for (int i = proto.getMessageTypeCount() - 1; i >= 0; i--) {
        if (!declaredTypes.contains(proto.getMessageType(i).getName())) {
          proto.removeMessageType(i);
        }
      }
      for (int i = proto.getEnumTypeCount() - 1; i >= 0; i--) {
        if (!declaredTypes.contains(proto.getEnumType(i).getName())) {
          proto.removeEnumType(i);
        }
      }
      for (int i = 0; i < proto.getDependencyCount(); i++) {
        final String original = canonicalNames.get(proto.getDependency(i));
        if (original != null) {
          proto.setDependency(i, original);
        }
      }
      final FileDescriptor descriptor =
          FileDescriptor.buildFrom(
              proto.build(), dependencies.values().toArray(FileDescriptor[]::new));
      descriptors.put(name, descriptor);
      return descriptor;
    } catch (Exception e) {
      throw new ConnectException(
          "Failed to parse Protobuf schema '" + name + "': " + e.getMessage(), e);
    }
  }

  private void collectDefinitions(
      List<SchemaReference> references,
      Map<String, ReferencedSchema> schemas,
      Map<String, String> definitions,
      Map<String, String> canonicalNames) {
    if (references == null) {
      return;
    }
    for (SchemaReference reference : references) {
      final String name = reference.getName();
      final ReferencedSchema schema = schemas.get(name);
      final String definition = schema.definition();
      if (definitions.putIfAbsent(name, definition) != null) {
        continue;
      }
      final ProtoContent content = new ProtoContent(name, definition);
      final String old = canonicalNames.put(content.getExpectedImportPath(), name);
      if (old != null && !old.equals(name)) {
        throw new ConnectException(
            "Conflicting Protobuf import paths '" + old + "' and '" + name + "'");
      }
      collectDefinitions(schema.references(), schemas, definitions, canonicalNames);
    }
  }

  private record ReferencedSchema(
      String subject,
      int version,
      ProtoFileElement element,
      String definition,
      List<SchemaReference> references) {}

  private static SchemaLookupResult<ProtobufSchema> result(
      ParsedSchema<ProtobufSchema> parsedSchema, long id, String subject) {
    return SchemaLookupResult.<ProtobufSchema>builder()
        .parsedSchema(parsedSchema)
        .globalId(id)
        .contentId(id)
        .artifactId(subject)
        .build();
  }
}

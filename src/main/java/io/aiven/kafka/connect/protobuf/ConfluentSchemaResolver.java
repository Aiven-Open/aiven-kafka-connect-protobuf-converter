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

import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Message;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.ProtoParser;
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
import io.apicurio.registry.utils.protobuf.schema.ProtobufSchema;
import org.apache.kafka.connect.errors.ConnectException;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Apicurio {@link SchemaResolver} backed by the Confluent-compatible Schema Registry API.
 *
 * <p>On writes the schema is derived from the Protobuf message produced from the Connect schema,
 * then registered (or looked up) under {@code <topic>-key} / {@code <topic>-value}. On reads the
 * global id embedded in the payload is used to fetch the schema. Apicurio's serde classes only
 * see a normal {@link SchemaLookupResult}, so no Apicurio registry client is involved.
 */
final class ConfluentSchemaResolver implements SchemaResolver<ProtobufSchema, Message> {

    private final ConfluentRegistryClient client;
    private final boolean autoRegister;
    private final Map<String, SchemaLookupResult<ProtobufSchema>> bySubjectAndSchema =
            new ConcurrentHashMap<>();
    private final Map<Long, SchemaLookupResult<ProtobufSchema>> byId = new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean();

    private volatile SchemaParser<ProtobufSchema, Message> schemaParser = new ProtobufSchemaParser<>();

    ConfluentSchemaResolver(ConfluentRegistryClient client, boolean autoRegister) {
        this.client = client;
        this.autoRegister = autoRegister;
    }

    @Override
    public void configure(Map<String, ?> configs, SchemaParser<ProtobufSchema, Message> schemaMapper) {
        if (schemaMapper != null) {
            this.schemaParser = schemaMapper;
        }
    }

    @Override
    public void setClientFacade(RegistryClientFacade clientFacade) {
        // Not used: this resolver talks to the Confluent-compatible API directly.
    }

    @Override
    public RegistryClientFacade getClientFacade() {
        return null;
    }

    @Override
    public void setArtifactResolverStrategy(
            ArtifactReferenceResolverStrategy<ProtobufSchema, Message> artifactResolverStrategy) {
        // Subject naming is handled here (TopicNameStrategy) and can be extended independently.
    }

    @Override
    public SchemaParser<ProtobufSchema, Message> getSchemaParser() {
        return schemaParser;
    }

    @Override
    public SchemaLookupResult<ProtobufSchema> resolveSchema(Record<Message> data) {
        if (!(data.metadata() instanceof SerdeMetadata metadata)) {
            throw new ConnectException("Confluent Protobuf converter requires Kafka record metadata");
        }

        final ParsedSchema<ProtobufSchema> parsedSchema = schemaParser.getSchemaFromData(data);
        final byte[] rawSchema = parsedSchema.getRawSchema();
        if (rawSchema == null) {
            throw new ConnectException("Could not derive a Protobuf schema from the Connect record");
        }
        final String schemaText = new String(rawSchema, StandardCharsets.UTF_8);
        final String subject = subject(metadata.getTopic(), metadata.isKey());
        final String cacheKey = subject + '\u0000' + schemaText;

        return bySubjectAndSchema.computeIfAbsent(cacheKey, key -> {
            final int id = autoRegister
                    ? client.register(subject, schemaText)
                    : client.lookup(subject, schemaText);
            return result(parsedSchema, id, subject);
        });
    }

    @Override
    public SchemaLookupResult<ProtobufSchema> resolveSchemaByArtifactReference(ArtifactReference reference) {
        final Long idValue = reference != null ? reference.getGlobalId() : null;
        if (idValue == null) {
            throw new ConnectException("Record does not contain a Protobuf schema id");
        }
        final long id = idValue;
        final SchemaLookupResult<ProtobufSchema> cached = byId.get(id);
        if (cached != null) {
            return cached;
        }

        final String schemaText = client.getSchemaById((int) id).getSchemaString();
        if (schemaText == null) {
            throw new ConnectException("Schema " + id + " has no content");
        }
        final ParsedSchema<ProtobufSchema> parsedSchema = parseSchemaText(schemaText);
        final SchemaLookupResult<ProtobufSchema> result = result(parsedSchema, id, null);
        byId.put(id, result);
        return result;
    }

    @Override
    public void reset() {
        bySubjectAndSchema.clear();
        byId.clear();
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
     * <p>Apicurio's default parser uses a faster descriptor builder that drops the proto3
     * {@code optional} label. Building the descriptor from the parsed {@code .proto} keeps that
     * information, which is needed to reconstruct optional Connect fields. References are still
     * delegated to Apicurio's parser.
     */
    private ParsedSchema<ProtobufSchema> parseSchemaText(String schemaText) {
        final byte[] rawSchema = schemaText.getBytes(StandardCharsets.UTF_8);
        try {
            final ProtoFileElement fileElement = ProtoParser.Companion.parse(
                    FileDescriptorUtils.DEFAULT_LOCATION, schemaText);
            final FileDescriptor fileDescriptor = FileDescriptorUtils.protoFileToFileDescriptor(fileElement);
            return new ParsedSchemaImpl<ProtobufSchema>()
                    .setParsedSchema(new ProtobufSchema(fileDescriptor, fileElement))
                    .setRawSchema(rawSchema);
        } catch (Exception e) {
            return new ParsedSchemaImpl<ProtobufSchema>()
                    .setParsedSchema(schemaParser.parseSchema(rawSchema, Map.of()))
                    .setRawSchema(rawSchema);
        }
    }

    private static String subject(String topic, boolean isKey) {
        return topic + (isKey ? "-key" : "-value");
    }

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

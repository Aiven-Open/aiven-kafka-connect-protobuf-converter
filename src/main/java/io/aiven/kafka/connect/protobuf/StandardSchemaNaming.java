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

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.TimestampProto;
import io.apicurio.registry.resolver.ParsedSchema;
import io.apicurio.registry.resolver.ParsedSchemaImpl;
import io.apicurio.registry.utils.protobuf.schema.FileDescriptorUtils;
import io.apicurio.registry.utils.protobuf.schema.ProtobufSchema;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;

/**
 * Makes the generated Protobuf schema use standard naming.
 *
 * <p>Standard naming uses the Connect schema name directly as the top-level message name, with no
 * synthetic {@code Value}/{@code Key} suffix. Apicurio's {@code ProtobufData} instead derives a
 * package and message name from the dotted Connect name and always capitalises the message name. To
 * bridge the two, the Connect name is hex-encoded into an internal package before descriptor
 * generation, then decoded back into the registered schema: {@code students} becomes {@code message
 * students} with no package, and {@code com.example.user} keeps its package and exact message name.
 */
final class StandardSchemaNaming {

  private static final String INTERNAL_PACKAGE = "io.aiven.kafka.connect.protobuf.internal";
  private static final String NAME_MARKER = INTERNAL_PACKAGE + ".n.";
  private static final String ENCODED_NAME_PREFIX = "n";
  private static final String DEFAULT_MESSAGE = "ConnectDefault1";
  private static final String INTERNAL_MESSAGE = "Value";
  private static final HexFormat HEX = HexFormat.of();

  private StandardSchemaNaming() {}

  /**
   * Rewrites a Connect schema name into the internal form used to carry the desired Protobuf name.
   *
   * <p>The internal marker is removed again before the schema is registered with Karapace. Struct
   * metadata and fields are copied unchanged.
   */
  static Schema canonicalSchema(Schema schema) {
    if (schema == null || schema.type() != Schema.Type.STRUCT) {
      return schema;
    }

    final SchemaBuilder builder = SchemaBuilder.struct().name(internalName(schema.name()));
    if (schema.isOptional()) {
      builder.optional();
    }
    if (schema.version() != null) {
      builder.version(schema.version());
    }
    if (schema.doc() != null) {
      builder.doc(schema.doc());
    }
    if (schema.parameters() != null) {
      builder.parameters(schema.parameters());
    }
    for (Field field : schema.fields()) {
      builder.field(field.name(), field.schema());
    }
    return builder.build();
  }

  /**
   * Converts an internally named parsed schema back into standard Protobuf naming.
   *
   * <p>Schemas that do not carry the internal marker are returned unchanged, so externally supplied
   * schemas and ordinary qualified names keep their original form.
   */
  static ParsedSchema<ProtobufSchema> normalize(ParsedSchema<ProtobufSchema> parsedSchema) {
    final ProtobufSchema protobufSchema = parsedSchema.getParsedSchema();
    if (protobufSchema == null) {
      return parsedSchema;
    }

    final FileDescriptor descriptor = protobufSchema.getFileDescriptor();
    final String internalPackage = descriptor.getPackage();
    if (!internalPackage.startsWith(NAME_MARKER)) {
      return parsedSchema;
    }

    final FileDescriptorProto.Builder file = descriptor.toProto().toBuilder();
    final boolean timestamps = replaceTimestampMarkers(file, internalPackage);
    final int rootIndex = rootMessageIndex(file);

    final DesiredName desired = decode(internalPackage);
    final String oldPackagePrefix = "." + internalPackage + ".";
    final String newPackagePrefix =
        desired.packageName().isEmpty() ? "." : "." + desired.packageName() + ".";
    final TypeNames names =
        new TypeNames(
            oldPackagePrefix + file.getMessageType(rootIndex).getName(),
            newPackagePrefix + desired.messageName(),
            oldPackagePrefix,
            newPackagePrefix);

    file.setPackage(desired.packageName());
    file.setName(fileName(desired.packageName(), desired.messageName()));
    file.getMessageTypeBuilder(rootIndex).setName(desired.messageName());
    rewriteTypeNames(file, names);

    try {
      final List<FileDescriptor> dependencies = new ArrayList<>(descriptor.getDependencies());
      if (timestamps) {
        dependencies.add(TimestampProto.getDescriptor());
      }
      final FileDescriptor normalized =
          FileDescriptor.buildFrom(file.build(), dependencies.toArray(new FileDescriptor[0]));
      final ProtobufSchema normalizedSchema =
          new ProtobufSchema(
              normalized, FileDescriptorUtils.fileDescriptorToProtoFile(file.build()));
      return new ParsedSchemaImpl<ProtobufSchema>()
          .setParsedSchema(normalizedSchema)
          .setRawSchema(
              normalizedSchema.getProtoFileElement().toSchema().getBytes(StandardCharsets.UTF_8))
          .setReferenceName(normalized.getName())
          .setSchemaReferences(parsedSchema.getSchemaReferences());
    } catch (Exception e) {
      throw new IllegalArgumentException("Could not normalize the generated Protobuf schema", e);
    }
  }

  /**
   * Returns the record name represented by a parsed schema.
   *
   * <p>For schemas generated by this converter, the name is decoded from the internal marker so it
   * is exactly the Connect schema name. Other schemas fall back to the package and first top-level
   * message name.
   */
  static String recordName(ParsedSchema<ProtobufSchema> parsedSchema) {
    final ProtobufSchema protobufSchema = parsedSchema.getParsedSchema();
    if (protobufSchema == null) {
      return null;
    }

    final FileDescriptor descriptor = protobufSchema.getFileDescriptor();
    final String packageName = descriptor.getPackage();
    if (packageName.startsWith(NAME_MARKER)) {
      return decode(packageName).fullName();
    }
    if (descriptor.getMessageTypes().isEmpty()) {
      return null;
    }

    final String messageName = descriptor.getMessageTypes().get(0).getName();
    return packageName.isEmpty() ? messageName : packageName + "." + messageName;
  }

  /**
   * Replaces the marker messages generated for Connect timestamps by {@code
   * google.protobuf.Timestamp}. Their fields have the same numbers and types, so the payload is
   * unchanged.
   *
   * @return true if the schema now imports the Timestamp file
   */
  private static boolean replaceTimestampMarkers(
      FileDescriptorProto.Builder file, String internalPackage) {
    final String prefix = "." + internalPackage + ".";
    final Set<String> markers = new HashSet<>();
    for (int i = file.getMessageTypeCount() - 1; i >= 0; i--) {
      if (LogicalTypes.isTimestampMarker(file.getMessageType(i))) {
        markers.add(prefix + file.getMessageType(i).getName());
        file.removeMessageType(i);
      }
    }
    if (markers.isEmpty()) {
      return false;
    }
    for (int i = 0; i < file.getMessageTypeCount(); i++) {
      replaceMarkerTypes(file.getMessageTypeBuilder(i), markers);
    }
    if (!file.getDependencyList().contains(LogicalTypes.TIMESTAMP_FILE)) {
      file.addDependency(LogicalTypes.TIMESTAMP_FILE);
    }
    return true;
  }

  private static void replaceMarkerTypes(DescriptorProto.Builder message, Set<String> markers) {
    for (int i = 0; i < message.getFieldCount(); i++) {
      final FieldDescriptorProto.Builder field = message.getFieldBuilder(i);
      if (field.hasTypeName() && markers.contains(field.getTypeName())) {
        field.setTypeName("." + LogicalTypes.TIMESTAMP_TYPE);
      }
    }
    for (int i = 0; i < message.getNestedTypeCount(); i++) {
      replaceMarkerTypes(message.getNestedTypeBuilder(i), markers);
    }
  }

  private static int rootMessageIndex(FileDescriptorProto.Builder file) {
    for (int i = 0; i < file.getMessageTypeCount(); i++) {
      if (INTERNAL_MESSAGE.equals(file.getMessageType(i).getName())) {
        return i;
      }
    }
    throw new IllegalArgumentException("Could not find the generated root Protobuf message");
  }

  private static String internalName(String connectName) {
    final String desiredName =
        connectName == null || connectName.isBlank() ? DEFAULT_MESSAGE : connectName;
    final String encoded =
        ENCODED_NAME_PREFIX + HEX.formatHex(desiredName.getBytes(StandardCharsets.UTF_8));
    return NAME_MARKER + encoded + "." + INTERNAL_MESSAGE;
  }

  private static DesiredName decode(String internalPackage) {
    final String encoded = internalPackage.substring(NAME_MARKER.length());
    if (!encoded.startsWith(ENCODED_NAME_PREFIX)) {
      throw new IllegalArgumentException("Could not decode the generated Protobuf schema name");
    }
    try {
      final String desiredName =
          new String(
              HEX.parseHex(encoded.substring(ENCODED_NAME_PREFIX.length())),
              StandardCharsets.UTF_8);
      return DesiredName.from(desiredName);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Could not decode the generated Protobuf schema name", e);
    }
  }

  private static String fileName(String packageName, String messageName) {
    return packageName.isEmpty()
        ? messageName + ".proto"
        : packageName.replace('.', '/') + "/" + messageName.toLowerCase(Locale.ROOT) + ".proto";
  }

  private static void rewriteTypeNames(FileDescriptorProto.Builder file, TypeNames names) {
    for (int i = 0; i < file.getMessageTypeCount(); i++) {
      rewriteMessageTypeNames(file.getMessageTypeBuilder(i), names);
    }
    for (int i = 0; i < file.getServiceCount(); i++) {
      final ServiceDescriptorProto.Builder service = file.getServiceBuilder(i);
      for (int j = 0; j < service.getMethodCount(); j++) {
        final var method = service.getMethodBuilder(j);
        if (method.hasInputType()) {
          method.setInputType(replace(method.getInputType(), names));
        }
        if (method.hasOutputType()) {
          method.setOutputType(replace(method.getOutputType(), names));
        }
      }
    }
  }

  private static void rewriteMessageTypeNames(DescriptorProto.Builder message, TypeNames names) {
    for (int i = 0; i < message.getFieldCount(); i++) {
      rewriteFieldTypeName(message.getFieldBuilder(i), names);
    }
    for (int i = 0; i < message.getExtensionCount(); i++) {
      rewriteFieldTypeName(message.getExtensionBuilder(i), names);
    }
    for (int i = 0; i < message.getNestedTypeCount(); i++) {
      rewriteMessageTypeNames(message.getNestedTypeBuilder(i), names);
    }
  }

  private static void rewriteFieldTypeName(FieldDescriptorProto.Builder field, TypeNames names) {
    if (field.hasTypeName()) {
      field.setTypeName(replace(field.getTypeName(), names));
    }
  }

  private static String replace(String value, TypeNames names) {
    if (value.equals(names.oldRoot())) {
      return names.newRoot();
    }
    if (value.startsWith(names.oldRoot() + ".")) {
      return names.newRoot() + value.substring(names.oldRoot().length());
    }
    if (value.startsWith(names.oldPackagePrefix())) {
      return names.newPackagePrefix() + value.substring(names.oldPackagePrefix().length());
    }
    return value;
  }

  private record DesiredName(String packageName, String messageName) {

    private String fullName() {
      return packageName.isEmpty() ? messageName : packageName + "." + messageName;
    }

    private static DesiredName from(String fullName) {
      final int lastDot = fullName.lastIndexOf('.');
      if (lastDot < 0) {
        return new DesiredName("", fullName);
      }
      return new DesiredName(fullName.substring(0, lastDot), fullName.substring(lastDot + 1));
    }
  }

  private record TypeNames(
      String oldRoot, String newRoot, String oldPackagePrefix, String newPackagePrefix) {}
}

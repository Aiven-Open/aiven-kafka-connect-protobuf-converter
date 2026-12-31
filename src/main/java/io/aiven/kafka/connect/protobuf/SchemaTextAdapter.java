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

import com.squareup.wire.schema.internal.parser.FieldElement;
import com.squareup.wire.schema.internal.parser.MessageElement;
import com.squareup.wire.schema.internal.parser.OptionElement;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.TypeElement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Adapts a parsed schema that uses nested helper messages and field options so that Apicurio's
 * {@code ProtobufData} reads it back with the original Connect types.
 *
 * <p>Three conventions are translated into the markers Apicurio understands, or that the reads in
 * {@link LogicalTypeReader} understand:
 *
 * <ul>
 *   <li>{@code (confluent.field_meta)} with {@code connect.type} {@code int8}/{@code int16} becomes
 *       the {@code json_name} marker used for those types;
 *   <li>{@code (confluent.field_meta)} with {@code scale} or {@code precision}, the parameters of a
 *       {@code confluent.type.Decimal} field, becomes a {@code json_name} marker that carries them,
 *       as the descriptor has no other place for them;
 *   <li>a nested {@code <Name>Entry} message with {@code key = 1} and {@code value = 2} that is
 *       used by a {@code repeated} field becomes a map entry.
 * </ul>
 *
 * <p>The schema text sent to or received from the registry is never changed; only the parsed copy
 * used to build descriptors is.
 */
final class SchemaTextAdapter {

  private static final String CONNECT_TYPE = "connect.type";
  private static final String JSON_NAME_INT8 = "__int8:";
  private static final String JSON_NAME_INT16 = "__int16:";
  private static final String SCALE = "scale";
  private static final String PRECISION = "precision";

  /** Prefix of the {@code json_name} of a Decimal field: {@code scale:precision:name}. */
  static final String JSON_NAME_DECIMAL = "__decimal:";

  private SchemaTextAdapter() {}

  static ProtoFileElement adapt(ProtoFileElement file) {
    final List<TypeElement> types = new ArrayList<>();
    for (TypeElement type : file.getTypes()) {
      types.add(type instanceof MessageElement message ? adapt(message) : type);
    }
    return new ProtoFileElement(
        file.getLocation(),
        file.getPackageName(),
        file.getSyntax(),
        file.getImports(),
        file.getPublicImports(),
        file.getWeakImports(),
        types,
        file.getServices(),
        file.getExtendDeclarations(),
        file.getOptions());
  }

  private static MessageElement adapt(MessageElement message) {
    final Set<String> entries = new HashSet<>();
    for (FieldElement field : message.getFields()) {
      if (field.getLabel() == com.squareup.wire.schema.Field.Label.REPEATED) {
        entries.add(field.getType());
      }
    }

    final List<TypeElement> nested = new ArrayList<>();
    for (TypeElement type : message.getNestedTypes()) {
      if (type instanceof MessageElement child) {
        final MessageElement adapted = adapt(child);
        nested.add(
            entries.contains(child.getName()) && isMapEntry(child) ? asMapEntry(adapted) : adapted);
      } else {
        nested.add(type);
      }
    }

    final List<FieldElement> fields = new ArrayList<>();
    for (FieldElement field : message.getFields()) {
      fields.add(adapt(field));
    }

    return new MessageElement(
        message.getLocation(),
        message.getName(),
        message.getDocumentation(),
        nested,
        message.getOptions(),
        message.getReserveds(),
        fields,
        message.getOneOfs(),
        message.getExtensions(),
        message.getGroups(),
        message.getExtendDeclarations());
  }

  private static boolean isMapEntry(MessageElement message) {
    final List<FieldElement> fields = message.getFields();
    return message.getName().endsWith("Entry")
        && fields.size() == 2
        && "key".equals(fields.get(0).getName())
        && fields.get(0).getTag() == 1
        && "value".equals(fields.get(1).getName())
        && fields.get(1).getTag() == 2
        && fields.stream()
            .noneMatch(f -> f.getLabel() == com.squareup.wire.schema.Field.Label.REPEATED);
  }

  private static MessageElement asMapEntry(MessageElement message) {
    final List<OptionElement> options = new ArrayList<>(message.getOptions());
    options.add(
        OptionElement.Companion.create("map_entry", OptionElement.Kind.BOOLEAN, "true", false));
    return new MessageElement(
        message.getLocation(),
        message.getName(),
        message.getDocumentation(),
        message.getNestedTypes(),
        options,
        message.getReserveds(),
        message.getFields(),
        message.getOneOfs(),
        message.getExtensions(),
        message.getGroups(),
        message.getExtendDeclarations());
  }

  private static FieldElement adapt(FieldElement field) {
    String connectType = null;
    String decimal = null;
    final List<OptionElement> options = new ArrayList<>();
    for (OptionElement option : field.getOptions()) {
      if ("confluent.field_meta".equals(option.getName())) {
        final Map<String, String> params = params(option);
        connectType = params.get(CONNECT_TYPE);
        decimal = decimalJsonName(field.getName(), params);
      } else {
        options.add(option);
      }
    }
    if (connectType == null && options.size() == field.getOptions().size()) {
      return field;
    }

    String jsonName = field.getJsonName();
    if (jsonName == null && "int8".equals(connectType)) {
      jsonName = JSON_NAME_INT8 + field.getName();
    } else if (jsonName == null && "int16".equals(connectType)) {
      jsonName = JSON_NAME_INT16 + field.getName();
    } else if (jsonName == null && connectType == null) {
      jsonName = decimal;
    }
    return new FieldElement(
        field.getLocation(),
        field.getLabel(),
        field.getType(),
        field.getName(),
        field.getDefaultValue(),
        jsonName,
        field.getTag(),
        field.getDocumentation(),
        options);
  }

  /** The {@code json_name} for a field with a scale or a precision, or null without either. */
  private static String decimalJsonName(String fieldName, Map<String, String> params) {
    final Integer scale = integer(params.get(SCALE));
    final Integer precision = integer(params.get(PRECISION));
    if (scale == null && precision == null) {
      return null;
    }
    return JSON_NAME_DECIMAL
        + (scale == null ? "" : scale)
        + ":"
        + (precision == null ? "" : precision)
        + ":"
        + fieldName;
  }

  private static Integer integer(String value) {
    try {
      return value == null ? null : Integer.valueOf(value);
    } catch (NumberFormatException e) {
      return null;
    }
  }

  @SuppressWarnings("unchecked")
  private static Map<String, String> params(OptionElement option) {
    final Map<String, String> result = new HashMap<>();
    if (!(option.getValue() instanceof Map<?, ?> value)) {
      return result;
    }
    final Object params = value.get("params");
    final List<Object> entries =
        params instanceof List<?> list
            ? (List<Object>) list
            : params == null ? List.of() : List.of(params);
    for (Object entry : entries) {
      if (entry instanceof Map<?, ?> param && param.get("key") != null) {
        result.put(String.valueOf(param.get("key")), String.valueOf(param.get("value")));
      }
    }
    return result;
  }
}

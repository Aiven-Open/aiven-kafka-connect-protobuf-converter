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

import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

/**
 * Normalises Kafka Connect converter configurations.
 *
 * <p>Kafka Connect passes the worker configuration plus converter-specific properties to {@code
 * Converter.configure}. Converters accept unprefixed keys such as {@code schema.registry.url} and
 * {@code basic.auth.credentials.source}; in a worker those keys are normally written as {@code
 * key.converter.*} or {@code value.converter.*}. Both forms are accepted here, with the
 * role-specific (prefixed) form taking precedence.
 */
public final class ConverterConfig extends AbstractConfig {

  /** Configuration key for the Karapace Schema Registry base URL. */
  public static final String SCHEMA_REGISTRY_URL = "schema.registry.url";

  /** Configuration key for the source of basic authentication credentials. */
  public static final String BASIC_AUTH_CREDENTIALS_SOURCE = "basic.auth.credentials.source";

  /** Configuration key for basic authentication credentials in the form username:password. */
  public static final String BASIC_AUTH_USER_INFO = "basic.auth.user.info";

  /** Configuration key controlling whether schemas are registered automatically. */
  public static final String AUTO_REGISTER_SCHEMAS = "auto.register.schemas";

  /** Configuration key selecting how subjects are named in the registry. */
  public static final String SUBJECT_NAME_STRATEGY = "subject.name.strategy";

  private static final String KEY_SUBJECT_NAME_STRATEGY = "key.subject.name.strategy";
  private static final String VALUE_SUBJECT_NAME_STRATEGY = "value.subject.name.strategy";
  private static final String USE_ID = "apicurio.registry.use-id";
  private static final String SEND_TYPE_REF = "apicurio.registry.serde.send-type-ref";
  private static final String READ_TYPE_REF = "apicurio.registry.serde.read-type-ref";
  private static final String SEND_INDEXES = "apicurio.registry.serde.send-indexes";
  private static final String READ_INDEXES = "apicurio.registry.serde.read-indexes";
  private static final String VALIDATION_ENABLED = "apicurio.registry.serde.validation-enabled";
  private static final String IS_KEY = "apicurio.registry.is-key";

  private static final ConfigDef CONFIG_DEF = configDef();

  private final String schemaRegistryUrl;
  private final boolean autoRegisterSchemas;
  private final SubjectNameStrategy subjectNameStrategy;
  private final Map<String, Object> clientConfigs;
  private final Map<String, Object> serdeConfigs;

  private ConverterConfig(
      String schemaRegistryUrl,
      boolean autoRegisterSchemas,
      SubjectNameStrategy subjectNameStrategy,
      Map<String, Object> clientConfigs,
      Map<String, Object> serdeConfigs) {
    super(CONFIG_DEF, serdeConfigs, false);
    this.schemaRegistryUrl = schemaRegistryUrl;
    this.autoRegisterSchemas = autoRegisterSchemas;
    this.subjectNameStrategy = subjectNameStrategy;
    this.clientConfigs = clientConfigs;
    this.serdeConfigs = serdeConfigs;
  }

  /**
   * Returns the public configuration definition for this converter.
   *
   * @return the converter ConfigDef
   */
  public static ConfigDef configDef() {
    return new ProtobufConfigDef();
  }

  static ConverterConfig of(Map<String, ?> configs, boolean isKey) {
    if (configs == null) {
      throw new ConfigException("Converter configuration must not be null");
    }

    final String prefix = isKey ? "key.converter." : "value.converter.";
    final Map<String, Object> normalised = new HashMap<>();
    configs.forEach(
        (key, value) -> {
          if (key != null) {
            normalised.put(key, value);
          }
        });
    configs.forEach(
        (key, value) -> {
          if (key != null && key.startsWith(prefix)) {
            normalised.put(key.substring(prefix.length()), value);
          }
        });

    // Accept the role-specific key.subject.name.strategy / value.subject.name.strategy aliases.
    // Prefixed converter settings take precedence over unprefixed ones, and the role-neutral key
    // takes precedence over the alias at the same level.
    final String roleSubjectNameStrategy =
        isKey ? KEY_SUBJECT_NAME_STRATEGY : VALUE_SUBJECT_NAME_STRATEGY;
    final String prefixedSubjectNameStrategy = prefix + SUBJECT_NAME_STRATEGY;
    final String prefixedRoleSubjectNameStrategy = prefix + roleSubjectNameStrategy;
    final Object configuredSubjectNameStrategy;
    if (configs.containsKey(prefixedSubjectNameStrategy)) {
      configuredSubjectNameStrategy = configs.get(prefixedSubjectNameStrategy);
    } else if (configs.containsKey(prefixedRoleSubjectNameStrategy)) {
      configuredSubjectNameStrategy = configs.get(prefixedRoleSubjectNameStrategy);
    } else if (configs.containsKey(SUBJECT_NAME_STRATEGY)) {
      configuredSubjectNameStrategy = configs.get(SUBJECT_NAME_STRATEGY);
    } else {
      configuredSubjectNameStrategy = configs.get(roleSubjectNameStrategy);
    }
    if (configuredSubjectNameStrategy != null) {
      normalised.put(SUBJECT_NAME_STRATEGY, configuredSubjectNameStrategy);
    }

    // Validate and parse the public configuration keys via ConfigDef.
    final AbstractConfig parsed = new AbstractConfig(CONFIG_DEF, normalised, false);

    final String schemaRegistryUrl = parsed.getString(SCHEMA_REGISTRY_URL);
    if (schemaRegistryUrl == null || schemaRegistryUrl.isBlank()) {
      throw new ConfigException(
          "Missing required configuration: "
              + SCHEMA_REGISTRY_URL
              + " (or "
              + prefix
              + SCHEMA_REGISTRY_URL
              + ")");
    }

    final Map<String, Object> clientConfigs = new HashMap<>(normalised);
    // RestService casts credential properties to String.
    asString(clientConfigs, BASIC_AUTH_CREDENTIALS_SOURCE);
    asString(clientConfigs, BASIC_AUTH_USER_INFO);

    final Map<String, Object> serdeConfigs = new HashMap<>(normalised);
    // Force the Protobuf wire format used by Karapace: [0x00][4-byte id][message indexes][payload].
    // Apicurio defaults include a length-delimited type reference, which Karapace readers
    // do not understand.
    serdeConfigs.put(USE_ID, "globalId");
    serdeConfigs.put(SEND_TYPE_REF, "false");
    serdeConfigs.put(READ_TYPE_REF, "false");
    serdeConfigs.put(SEND_INDEXES, "true");
    serdeConfigs.put(READ_INDEXES, "true");
    serdeConfigs.put(VALIDATION_ENABLED, "false");
    serdeConfigs.put(IS_KEY, isKey);

    final boolean autoRegister = parsed.getBoolean(AUTO_REGISTER_SCHEMAS);
    final SubjectNameStrategy subjectNameStrategy =
        SubjectNameStrategy.fromConfig(parsed.getString(SUBJECT_NAME_STRATEGY));

    return new ConverterConfig(
        schemaRegistryUrl.trim(), autoRegister, subjectNameStrategy, clientConfigs, serdeConfigs);
  }

  private static void asString(Map<String, Object> configs, String key) {
    Object value = configs.get(key);
    if (value != null && !(value instanceof String)) {
      configs.put(key, String.valueOf(value));
    }
  }

  String schemaRegistryUrl() {
    return schemaRegistryUrl;
  }

  boolean autoRegisterSchemas() {
    return autoRegisterSchemas;
  }

  SubjectNameStrategy subjectNameStrategy() {
    return subjectNameStrategy;
  }

  Map<String, Object> clientConfigs() {
    return clientConfigs;
  }

  Map<String, Object> serdeConfigs() {
    return serdeConfigs;
  }
}

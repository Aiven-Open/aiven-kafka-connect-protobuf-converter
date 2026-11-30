/*
 * Copyright 2026 Aiven Ltd.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.aiven.kafka.connect.protobuf;

import org.apache.kafka.common.config.ConfigException;

import java.util.HashMap;
import java.util.Map;

/**
 * Normalises Kafka Connect converter configurations.
 *
 * <p>Kafka Connect passes the worker configuration plus converter-specific properties to
 * {@code Converter.configure}. Converters in the Confluent ecosystem accept unprefixed keys such
 * as {@code schema.registry.url} and {@code basic.auth.credentials.source}; in a worker those keys
 * are normally written as {@code key.converter.*} or {@code value.converter.*}. Both forms are
 * accepted here, with the role-specific (prefixed) form taking precedence.
 */
final class ConverterConfig {

    static final String SCHEMA_REGISTRY_URL = "schema.registry.url";
    static final String BASIC_AUTH_CREDENTIALS_SOURCE = "basic.auth.credentials.source";
    static final String BASIC_AUTH_USER_INFO = "basic.auth.user.info";
    static final String AUTO_REGISTER_SCHEMAS = "auto.register.schemas";

    private static final String USE_ID = "apicurio.registry.use-id";
    private static final String SEND_TYPE_REF = "apicurio.registry.serde.send-type-ref";
    private static final String READ_TYPE_REF = "apicurio.registry.serde.read-type-ref";
    private static final String SEND_INDEXES = "apicurio.registry.serde.send-indexes";
    private static final String READ_INDEXES = "apicurio.registry.serde.read-indexes";
    private static final String VALIDATION_ENABLED = "apicurio.registry.serde.validation-enabled";
    private static final String IS_KEY = "apicurio.registry.is-key";

    private final String schemaRegistryUrl;
    private final boolean autoRegisterSchemas;
    private final Map<String, Object> clientConfigs;
    private final Map<String, Object> serdeConfigs;

    private ConverterConfig(String schemaRegistryUrl, boolean autoRegisterSchemas,
                            Map<String, Object> clientConfigs, Map<String, Object> serdeConfigs) {
        this.schemaRegistryUrl = schemaRegistryUrl;
        this.autoRegisterSchemas = autoRegisterSchemas;
        this.clientConfigs = clientConfigs;
        this.serdeConfigs = serdeConfigs;
    }

    static ConverterConfig of(Map<String, ?> configs, boolean isKey) {
        if (configs == null) {
            throw new ConfigException("Converter configuration must not be null");
        }

        final String prefix = isKey ? "key.converter." : "value.converter.";
        final Map<String, Object> normalised = new HashMap<>();
        configs.forEach((key, value) -> {
            if (key != null) {
                normalised.put(key, value);
            }
        });
        configs.forEach((key, value) -> {
            if (key != null && key.startsWith(prefix)) {
                normalised.put(key.substring(prefix.length()), value);
            }
        });

        final Object urlValue = normalised.get(SCHEMA_REGISTRY_URL);
        if (urlValue == null || String.valueOf(urlValue).isBlank()) {
            throw new ConfigException("Missing required configuration: " + SCHEMA_REGISTRY_URL
                    + " (or " + prefix + SCHEMA_REGISTRY_URL + ")");
        }

        final Map<String, Object> clientConfigs = new HashMap<>(normalised);
        // RestService casts credential properties to String.
        asString(clientConfigs, BASIC_AUTH_CREDENTIALS_SOURCE);
        asString(clientConfigs, BASIC_AUTH_USER_INFO);

        final Map<String, Object> serdeConfigs = new HashMap<>(normalised);
        // Force the Confluent Protobuf wire format: [0x00][4-byte id][message indexes][payload].
        // Apicurio defaults include a length-delimited type reference, which Confluent readers
        // do not understand.
        serdeConfigs.put(USE_ID, "globalId");
        serdeConfigs.put(SEND_TYPE_REF, "false");
        serdeConfigs.put(READ_TYPE_REF, "false");
        serdeConfigs.put(SEND_INDEXES, "true");
        serdeConfigs.put(READ_INDEXES, "true");
        serdeConfigs.put(VALIDATION_ENABLED, "false");
        serdeConfigs.put(IS_KEY, isKey);

        boolean autoRegister = Boolean.parseBoolean(
                String.valueOf(normalised.getOrDefault(AUTO_REGISTER_SCHEMAS, "true")));

        return new ConverterConfig(String.valueOf(urlValue).trim(), autoRegister,
                clientConfigs, serdeConfigs);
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

    Map<String, Object> clientConfigs() {
        return clientConfigs;
    }

    Map<String, Object> serdeConfigs() {
        return serdeConfigs;
    }
}

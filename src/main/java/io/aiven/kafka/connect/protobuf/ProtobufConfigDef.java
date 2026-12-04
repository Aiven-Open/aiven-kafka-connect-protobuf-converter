/*
 * Copyright Aiven Oy and project contributors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 *     SPDX-License-Identifier: Apache-2.0
 */
package io.aiven.kafka.connect.protobuf;

import io.aiven.commons.kafka.config.validator.EnumValidator;
import org.apache.kafka.common.config.ConfigDef;

/** Configuration definition for the Protobuf converter. */
public class ProtobufConfigDef extends ConfigDef {
  private static final ConfigDef.Validator SUBJECT_NAME_STRATEGY_VALIDATOR =
      EnumValidator.caseSensitive(SubjectNameStrategy.class);

  /** Constructor. */
  public ProtobufConfigDef() {
    super();
    this.define(
            ConverterConfig.SCHEMA_REGISTRY_URL,
            ConfigDef.Type.STRING,
            NO_DEFAULT_VALUE,
            ConfigDef.Importance.HIGH,
            "Schema Registry base URL, for example https://host:port.")
        .define(
            ConverterConfig.AUTO_REGISTER_SCHEMAS,
            ConfigDef.Type.BOOLEAN,
            true,
            ConfigDef.Importance.MEDIUM,
            "Whether to register schemas automatically when serializing data.")
        .define(
            ConverterConfig.KEY_SUBJECT_NAME_STRATEGY,
            ConfigDef.Type.STRING,
            SubjectNameStrategy.TopicNameStrategy.name(),
            SUBJECT_NAME_STRATEGY_VALIDATOR,
            ConfigDef.Importance.MEDIUM,
            subjectNameStrategyDocumentation("key"))
        .define(
            ConverterConfig.VALUE_SUBJECT_NAME_STRATEGY,
            ConfigDef.Type.STRING,
            SubjectNameStrategy.TopicNameStrategy.name(),
            SUBJECT_NAME_STRATEGY_VALIDATOR,
            ConfigDef.Importance.MEDIUM,
            subjectNameStrategyDocumentation("value"))
        .define(
            ConverterConfig.BASIC_AUTH_CREDENTIALS_SOURCE,
            ConfigDef.Type.STRING,
            null,
            ConfigDef.Importance.MEDIUM,
            "Source of basic authentication credentials for the Schema Registry, for example USER_INFO.")
        .define(
            ConverterConfig.BASIC_AUTH_USER_INFO,
            ConfigDef.Type.PASSWORD,
            null,
            ConfigDef.Importance.MEDIUM,
            "Basic authentication credentials in the form username:password. "
                + "Used when basic.auth.credentials.source is set to USER_INFO.");
  }

  private static String subjectNameStrategyDocumentation(String role) {
    return "Strategy used to name registry subjects for "
        + role
        + " converters. Defaults to TopicNameStrategy, which uses <topic>-"
        + role
        + "; RecordNameStrategy uses the record name; "
        + "TopicRecordNameStrategy uses <topic>-<record name>.";
  }
}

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

import static io.aiven.kafka.connect.protobuf.ConverterConfig.AUTO_REGISTER_SCHEMAS;
import static io.aiven.kafka.connect.protobuf.ConverterConfig.BASIC_AUTH_CREDENTIALS_SOURCE;
import static io.aiven.kafka.connect.protobuf.ConverterConfig.BASIC_AUTH_USER_INFO;
import static io.aiven.kafka.connect.protobuf.ConverterConfig.SCHEMA_REGISTRY_URL;

import org.apache.kafka.common.config.ConfigDef;

/** Configuration definition for the Protobuf converter. */
public class ProtobufConfigDef extends ConfigDef {
  /** Constructor. */
  public ProtobufConfigDef() {
    super();
    this.define(
            SCHEMA_REGISTRY_URL,
            ConfigDef.Type.STRING,
            NO_DEFAULT_VALUE,
            ConfigDef.Importance.HIGH,
            "Karapace Schema Registry base URL, for example https://host:port.")
        .define(
            AUTO_REGISTER_SCHEMAS,
            ConfigDef.Type.BOOLEAN,
            true,
            ConfigDef.Importance.MEDIUM,
            "Whether to register schemas automatically when serializing data.")
        .define(
            ConverterConfig.SUBJECT_NAME_STRATEGY,
            ConfigDef.Type.STRING,
            SubjectNameStrategy.TOPIC_NAME.configName(),
            ConfigDef.ValidString.in(SubjectNameStrategy.configNames()),
            ConfigDef.Importance.MEDIUM,
            "Strategy used to name registry subjects. TopicNameStrategy uses <topic>-key and "
                + "<topic>-value; RecordNameStrategy uses the record name; "
                + "TopicRecordNameStrategy uses <topic>-<record name>.")
        .define(
            BASIC_AUTH_CREDENTIALS_SOURCE,
            ConfigDef.Type.STRING,
            null,
            ConfigDef.Importance.MEDIUM,
            "Source of basic authentication credentials for Karapace Schema Registry, for example USER_INFO.")
        .define(
            BASIC_AUTH_USER_INFO,
            ConfigDef.Type.PASSWORD,
            null,
            ConfigDef.Importance.MEDIUM,
            "Basic authentication credentials in the form username:password. "
                + "Used when basic.auth.credentials.source is set to USER_INFO.");
  }
}

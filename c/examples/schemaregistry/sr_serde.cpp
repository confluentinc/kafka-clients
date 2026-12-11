/*
 * Copyright 2026 Confluent Inc.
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

// The libschemaregistry serdes behind sr_serde.h.

#include "sr_serde.h"

#include <cstdlib>
#include <cstring>
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include <avro/Generic.hh>
#include <avro/ValidSchema.hh>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/descriptor.pb.h>
#include <google/protobuf/dynamic_message.h>
#include <nlohmann/json.hpp>

#include "schemaregistry/rest/ClientConfiguration.h"
#include "schemaregistry/rest/SchemaRegistryClient.h"
#include "schemaregistry/rest/model/Schema.h"
#include "schemaregistry/serdes/Serde.h"
#include "schemaregistry/serdes/SerdeConfig.h"
#include "schemaregistry/serdes/SerdeTypes.h"
#include "schemaregistry/serdes/avro/AvroDeserializer.h"
#include "schemaregistry/serdes/avro/AvroSerializer.h"
#include "schemaregistry/serdes/json/JsonDeserializer.h"
#include "schemaregistry/serdes/json/JsonSerializer.h"
#include "schemaregistry/serdes/protobuf/ProtobufDeserializer.h"
#include "schemaregistry/serdes/protobuf/ProtobufSerializer.h"

namespace sr = schemaregistry;
namespace gpb = google::protobuf;

struct sr_client {
    std::shared_ptr<sr::rest::ISchemaRegistryClient> client;
};

namespace {

// The format's name in the error messages, as the Rust examples spell it.
const char *format_name(sr_format_t format) {
    switch (format) {
    case SR_FORMAT_AVRO:
        return "Avro";
    case SR_FORMAT_PROTOBUF:
        return "Protobuf";
    case SR_FORMAT_JSON:
        return "JSON";
    }
    return "";
}

sr::serdes::SerdeFormat serde_format(sr_format_t format) {
    switch (format) {
    case SR_FORMAT_AVRO:
        return sr::serdes::SerdeFormat::Avro;
    case SR_FORMAT_PROTOBUF:
        return sr::serdes::SerdeFormat::Protobuf;
    case SR_FORMAT_JSON:
        return sr::serdes::SerdeFormat::Json;
    }
    return sr::serdes::SerdeFormat::Avro;
}

// The value context of `topic`: the schema id travels in the payload prefix,
// so the record headers are left out.
sr::serdes::SerializationContext value_context(const char *topic, sr_format_t format) {
    return sr::serdes::SerializationContext(topic, sr::serdes::SerdeType::Value, serde_format(format), std::nullopt);
}

kafka_common_Error_t *serialization_error(const std::string &message) {
    return kafka_common_Error_serialization(message.c_str());
}

char *copy_string(const std::string &text) {
    char *copy = static_cast<char *>(std::malloc(text.size() + 1));
    if (copy == nullptr) {
        throw std::bad_alloc();
    }
    std::memcpy(copy, text.c_str(), text.size() + 1);
    return copy;
}

sr_user_t *new_user(const std::string &name, int64_t favorite_number, const std::string &favorite_color) {
    sr_user_t *user = static_cast<sr_user_t *>(std::calloc(1, sizeof(sr_user_t)));
    if (user == nullptr) {
        throw std::bad_alloc();
    }
    try {
        user->name = copy_string(name);
        user->favorite_number = favorite_number;
        user->favorite_color = copy_string(favorite_color);
    } catch (...) {
        sr_user_destroy(user);
        throw;
    }
    return user;
}

// The descriptor of the `User` message (see sr_serde.h), as protoc would
// generate it, built at run time so the examples need no protoc.
class UserDescriptor {
  public:
    UserDescriptor() {
        gpb::FileDescriptorProto file;
        file.set_name("user.proto");
        file.set_package("io.confluent.examples");
        file.set_syntax("proto3");
        gpb::DescriptorProto *message = file.add_message_type();
        message->set_name("User");
        add_field(message, "name", 1, gpb::FieldDescriptorProto::TYPE_STRING);
        add_field(message, "favorite_number", 2, gpb::FieldDescriptorProto::TYPE_INT64);
        add_field(message, "favorite_color", 3, gpb::FieldDescriptorProto::TYPE_STRING);
        if (pool_.BuildFile(file) == nullptr) {
            throw std::runtime_error("the User descriptor is invalid");
        }
        descriptor_ = pool_.FindMessageTypeByName("io.confluent.examples.User");
    }

    // A new, empty `User` message, freed by the caller.
    std::unique_ptr<gpb::Message> new_message() {
        return std::unique_ptr<gpb::Message>(factory_.GetPrototype(descriptor_)->New());
    }

  private:
    static void add_field(gpb::DescriptorProto *message, const char *name, int number,
                          gpb::FieldDescriptorProto::Type type) {
        gpb::FieldDescriptorProto *field = message->add_field();
        field->set_name(name);
        field->set_number(number);
        field->set_label(gpb::FieldDescriptorProto::LABEL_OPTIONAL);
        field->set_type(type);
    }

    gpb::DescriptorPool pool_;
    gpb::DynamicMessageFactory factory_;
    const gpb::Descriptor *descriptor_ = nullptr;
};

sr::serdes::SerializerConfig serializer_config(sr_format_t format) {
    sr::serdes::SerializerConfig config;
    // Registers the schema under the `<topic>-value` subject, the registry's
    // conventional naming. The default `Associated` strategy first asks the
    // registry for a topic association: an extra round trip the examples do
    // not need.
    config.subject_name_strategy_type = sr::serdes::SubjectNameStrategyType::Topic;
    config.validate = format == SR_FORMAT_JSON;
    return config;
}

sr::serdes::DeserializerConfig deserializer_config(sr_format_t format) {
    sr::serdes::DeserializerConfig config;
    config.subject_name_strategy_type = sr::serdes::SubjectNameStrategyType::Topic;
    config.validate = format == SR_FORMAT_JSON;
    return config;
}

const ::avro::GenericDatum &avro_field(const ::avro::GenericRecord &record, const char *name) {
    if (!record.hasField(name)) {
        throw std::runtime_error(std::string("missing field `") + name + "`");
    }
    return record.field(name);
}

std::string avro_string(const ::avro::GenericRecord &record, const char *name) {
    const ::avro::GenericDatum &datum = avro_field(record, name);
    if (datum.type() != ::avro::AVRO_STRING) {
        throw std::runtime_error(std::string("field `") + name + "` is not a string");
    }
    return datum.value<std::string>();
}

int64_t avro_long(const ::avro::GenericRecord &record, const char *name) {
    const ::avro::GenericDatum &datum = avro_field(record, name);
    if (datum.type() == ::avro::AVRO_LONG) {
        return datum.value<int64_t>();
    }
    if (datum.type() == ::avro::AVRO_INT) {
        return datum.value<int32_t>();
    }
    throw std::runtime_error(std::string("field `") + name + "` is not a long");
}

}  // namespace

struct sr_serializer {
    sr_format_t format;
    std::unique_ptr<sr::serdes::avro::AvroSerializer> avro;
    ::avro::ValidSchema avro_schema;
    std::unique_ptr<sr::serdes::protobuf::ProtobufSerializer<gpb::Message>> protobuf;
    std::unique_ptr<UserDescriptor> user_descriptor;
    std::unique_ptr<sr::serdes::json::JsonSerializer> json;
    kafka_common_serialization_Serializer_t *handle = nullptr;
    bool handle_taken = false;

    // Encodes `user` in the Confluent wire format.
    std::vector<uint8_t> serialize(const char *topic, const sr_user_t &user) {
        auto context = value_context(topic, format);
        switch (format) {
        case SR_FORMAT_AVRO: {
            ::avro::GenericDatum datum(avro_schema);
            auto &record = datum.value<::avro::GenericRecord>();
            record.setFieldAt(record.fieldIndex("name"), ::avro::GenericDatum(std::string(user.name)));
            record.setFieldAt(record.fieldIndex("favorite_number"), ::avro::GenericDatum(user.favorite_number));
            record.setFieldAt(record.fieldIndex("favorite_color"),
                              ::avro::GenericDatum(std::string(user.favorite_color)));
            return avro->serialize(context, datum);
        }
        case SR_FORMAT_PROTOBUF: {
            // The schema comes from the message's own descriptor.
            std::unique_ptr<gpb::Message> message = user_descriptor->new_message();
            const gpb::Descriptor *descriptor = message->GetDescriptor();
            const gpb::Reflection *reflection = message->GetReflection();
            reflection->SetString(message.get(), descriptor->FindFieldByName("name"), user.name);
            reflection->SetInt64(message.get(), descriptor->FindFieldByName("favorite_number"),
                                 user.favorite_number);
            reflection->SetString(message.get(), descriptor->FindFieldByName("favorite_color"),
                                  user.favorite_color);
            return protobuf->serialize(context, *message);
        }
        case SR_FORMAT_JSON: {
            nlohmann::json value = {
                {"name", user.name},
                {"favorite_number", user.favorite_number},
                {"favorite_color", user.favorite_color},
            };
            return json->serialize(context, value);
        }
        }
        throw std::logic_error("unknown format");
    }
};

struct sr_deserializer {
    sr_format_t format;
    std::unique_ptr<sr::serdes::avro::AvroDeserializer> avro;
    std::unique_ptr<sr::serdes::protobuf::ProtobufDeserializer<gpb::Message>> protobuf;
    std::unique_ptr<sr::serdes::json::JsonDeserializer> json;
    kafka_common_serialization_Deserializer_t *handle = nullptr;
    bool handle_taken = false;
};

namespace {

void serialize_async(void *self, const char *topic, const void *data, const kafka_CancellationToken_t* cancellation_token, int64_t callback_id) {
    (void)cancellation_token;
    auto *serializer = static_cast<sr_serializer *>(self);
    // A null value stays null, as Java's serializers recommend.
    if (data == nullptr) {
        kafka_common_serialization_Serializer__set_callback_result(serializer->handle, callback_id, nullptr, nullptr);
        return;
    }
    try {
        std::vector<uint8_t> bytes = serializer->serialize(topic, *static_cast<const sr_user_t *>(data));
        kafka_Bytes_t result = {bytes.data(), static_cast<int32_t>(bytes.size())};
        // The bytes are copied before this returns.
        kafka_common_serialization_Serializer__set_callback_result(serializer->handle, callback_id, &result, nullptr);
    } catch (const std::exception &e) {
        kafka_common_serialization_Serializer__set_callback_result(
            serializer->handle, callback_id, nullptr,
            serialization_error(std::string("cannot serialize the ") + format_name(serializer->format) +
                                " record for topic " + topic + ": " + e.what()));
    }
}

// The record's bytes, as the vector libschemaregistry takes.
std::vector<uint8_t> payload(kafka_Bytes_t data) {
    if (data.data == nullptr) {
        return {};
    }
    return std::vector<uint8_t>(data.data, data.data + data.len);
}

void deserialize_async(void *self, const char *topic, kafka_Bytes_t data, const kafka_CancellationToken_t* cancellation_token, int64_t callback_id) {
    (void)cancellation_token;
    auto *deserializer = static_cast<sr_deserializer *>(self);
    const std::string format = format_name(deserializer->format);
    auto context = value_context(topic, deserializer->format);
    std::vector<uint8_t> bytes = payload(data);
    kafka_common_Error_t *error = nullptr;
    sr_user_t *user = nullptr;
    // Decoding, then mapping the decoded value onto `sr_user_t`, each with the
    // message of the matching Rust example.
    try {
        switch (deserializer->format) {
        case SR_FORMAT_AVRO: {
            sr::serdes::avro::NamedValue decoded = deserializer->avro->deserialize(context, bytes);
            try {
                if (decoded.value.type() != ::avro::AVRO_RECORD) {
                    throw std::runtime_error("the value is not a record");
                }
                const auto &record = decoded.value.value<::avro::GenericRecord>();
                user = new_user(avro_string(record, "name"), avro_long(record, "favorite_number"),
                                avro_string(record, "favorite_color"));
            } catch (const std::exception &e) {
                error = serialization_error("the Avro record from topic " + std::string(topic) +
                                            " does not fit the type: " + e.what());
            }
            break;
        }
        case SR_FORMAT_PROTOBUF: {
            std::unique_ptr<gpb::Message> message = deserializer->protobuf->deserialize(context, bytes);
            // As a generated message would, a field the writer's schema lacks
            // reads as its default.
            const gpb::Descriptor *descriptor = message->GetDescriptor();
            const gpb::Reflection *reflection = message->GetReflection();
            auto string_field = [&](const char *name) {
                const gpb::FieldDescriptor *field = descriptor->FindFieldByName(name);
                return field != nullptr && field->type() == gpb::FieldDescriptor::TYPE_STRING
                           ? reflection->GetString(*message, field)
                           : std::string();
            };
            const gpb::FieldDescriptor *number = descriptor->FindFieldByName("favorite_number");
            int64_t favorite_number = number != nullptr && number->type() == gpb::FieldDescriptor::TYPE_INT64
                                          ? reflection->GetInt64(*message, number)
                                          : 0;
            user = new_user(string_field("name"), favorite_number, string_field("favorite_color"));
            break;
        }
        case SR_FORMAT_JSON: {
            nlohmann::json value = deserializer->json->deserialize(context, bytes);
            try {
                user = new_user(value.at("name").get<std::string>(), value.at("favorite_number").get<int64_t>(),
                                value.at("favorite_color").get<std::string>());
            } catch (const std::exception &e) {
                error = serialization_error("the JSON record from topic " + std::string(topic) +
                                            " does not fit the type: " + e.what());
            }
            break;
        }
        }
    } catch (const std::exception &e) {
        error = serialization_error("cannot deserialize the " + format + " record from topic " + std::string(topic) +
                                    ": " + e.what());
    }
    kafka_common_serialization_Deserializer__set_callback_result(deserializer->handle, callback_id,
                                                                 error == nullptr ? user : nullptr, error);
}

}  // namespace

extern "C" {

void sr_user_destroy(sr_user_t *user) {
    if (user == nullptr) {
        return;
    }
    std::free(user->name);
    std::free(user->favorite_color);
    std::free(user);
}

sr_client_t *sr_client_new(const char *url, kafka_common_Error_t **out_err) {
    try {
        auto config = std::make_shared<sr::rest::ClientConfiguration>(std::vector<std::string>{url});
        return new sr_client{sr::rest::SchemaRegistryClient::newClient(config)};
    } catch (const std::exception &e) {
        *out_err = serialization_error(std::string("cannot create the Schema Registry client: ") + e.what());
        return nullptr;
    }
}

void sr_client_destroy(sr_client_t *client) {
    delete client;
}

sr_serializer_t *sr_serializer_new(sr_client_t *client, sr_format_t format, const char *schema,
                                   kafka_common_Error_t **out_err) {
    auto serializer = std::make_unique<sr_serializer>();
    serializer->format = format;
    try {
        std::optional<sr::rest::model::Schema> registered;
        if (schema != nullptr) {
            sr::rest::model::Schema value;
            value.setSchemaType(format == SR_FORMAT_AVRO ? "AVRO" : "JSON");
            value.setSchema(schema);
            registered = value;
        }
        auto config = serializer_config(format);
        switch (format) {
        case SR_FORMAT_AVRO:
            serializer->avro_schema = sr::serdes::avro::AvroSerializer::compileJsonSchema(schema);
            serializer->avro =
                std::make_unique<sr::serdes::avro::AvroSerializer>(client->client, registered, nullptr, config);
            break;
        case SR_FORMAT_PROTOBUF:
            serializer->user_descriptor = std::make_unique<UserDescriptor>();
            serializer->protobuf = std::make_unique<sr::serdes::protobuf::ProtobufSerializer<gpb::Message>>(
                client->client, std::nullopt, nullptr, config);
            break;
        case SR_FORMAT_JSON:
            serializer->json =
                std::make_unique<sr::serdes::json::JsonSerializer>(client->client, registered, nullptr, config);
            break;
        }
    } catch (const std::exception &e) {
        *out_err = serialization_error(std::string("cannot create the ") + format_name(format) +
                                       " serializer: " + e.what());
        return nullptr;
    }
    serializer->handle =
        kafka_common_serialization_Serializer_new_async(serializer.get(), serialize_async, nullptr, nullptr, nullptr);
    return serializer.release();
}

kafka_common_serialization_Serializer_t *sr_serializer_take_handle(sr_serializer_t *serializer) {
    serializer->handle_taken = true;
    return serializer->handle;
}

void sr_serializer_destroy(sr_serializer_t *serializer) {
    if (serializer == nullptr) {
        return;
    }
    if (!serializer->handle_taken) {
        kafka_common_serialization_Serializer_destroy(serializer->handle);
    }
    delete serializer;
}

sr_deserializer_t *sr_deserializer_new(sr_client_t *client, sr_format_t format, kafka_common_Error_t **out_err) {
    auto deserializer = std::make_unique<sr_deserializer>();
    deserializer->format = format;
    try {
        auto config = deserializer_config(format);
        switch (format) {
        case SR_FORMAT_AVRO:
            deserializer->avro = std::make_unique<sr::serdes::avro::AvroDeserializer>(client->client, nullptr, config);
            break;
        case SR_FORMAT_PROTOBUF:
            deserializer->protobuf = std::make_unique<sr::serdes::protobuf::ProtobufDeserializer<gpb::Message>>(
                client->client, nullptr, config);
            break;
        case SR_FORMAT_JSON:
            deserializer->json = std::make_unique<sr::serdes::json::JsonDeserializer>(client->client, nullptr, config);
            break;
        }
    } catch (const std::exception &e) {
        *out_err = serialization_error(std::string("cannot create the ") + format_name(format) +
                                       " deserializer: " + e.what());
        return nullptr;
    }
    deserializer->handle = kafka_common_serialization_Deserializer_new_async(deserializer.get(), deserialize_async,
                                                                             nullptr, nullptr, nullptr, nullptr);
    return deserializer.release();
}

kafka_common_serialization_Deserializer_t *sr_deserializer_take_handle(sr_deserializer_t *deserializer) {
    deserializer->handle_taken = true;
    return deserializer->handle;
}

void sr_deserializer_destroy(sr_deserializer_t *deserializer) {
    if (deserializer == nullptr) {
        return;
    }
    if (!deserializer->handle_taken) {
        kafka_common_serialization_Deserializer_destroy(deserializer->handle);
    }
    delete deserializer;
}

}  // extern "C"

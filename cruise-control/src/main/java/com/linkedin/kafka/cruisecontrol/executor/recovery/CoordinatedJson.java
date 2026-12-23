/*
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

package com.linkedin.kafka.cruisecontrol.executor.recovery;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.TreeMap;


/** Strict wire decoding without requiring the platform or a Jackson JavaTime dependency. */
final class CoordinatedJson {
  private static final ObjectMapper MAPPER = mapper();

  private CoordinatedJson() { }

  static JsonNode parse(String body) {
    try {
      return MAPPER.readTree(body);
    } catch (JsonProcessingException invalid) {
      throw new IllegalArgumentException("Invalid coordinated JSON", invalid);
    }
  }

  static <V> V decode(JsonNode node, Class<V> type) {
    try {
      return MAPPER.treeToValue(object(node, type.getSimpleName()), type);
    } catch (JsonProcessingException invalid) {
      throw new IllegalArgumentException("Invalid " + type.getSimpleName() + ": " + invalid.getOriginalMessage(), invalid);
    }
  }

  static JsonNode child(JsonNode node, String name) {
    JsonNode value = object(node, name).get(name);
    if (value == null || value.isNull()) {
      throw new IllegalArgumentException(name + " is required");
    }
    return value;
  }

  static JsonNode object(JsonNode node, String name) {
    if (node == null || !node.isObject()) {
      throw new IllegalArgumentException(name + " must be an object");
    }
    return node;
  }

  static String text(JsonNode node, String name) {
    if (node == null || !node.isTextual() || node.textValue().isBlank()) {
      throw new IllegalArgumentException(name + " must be a non-blank string");
    }
    return node.textValue();
  }

  static String controlHash(JsonNode settings) {
    var document = new TreeMap<String, Object>();
    document.put("slo", sorted(child(settings, "slo")));
    document.put("control", sorted(child(child(settings, "recovery"), "control")));
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(MAPPER.writeValueAsBytes(document)));
    } catch (JsonProcessingException | NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("Cannot canonicalize control settings", impossible);
    }
  }

  private static Object sorted(JsonNode node) {
    if (node.isObject()) {
      var result = new TreeMap<String, Object>();
      node.fields().forEachRemaining(entry -> result.put(entry.getKey(), sorted(entry.getValue())));
      return result;
    }
    if (node.isArray()) {
      var result = new ArrayList<>();
      node.forEach(item -> result.add(sorted(item)));
      return result;
    }
    return node;
  }

  private static ObjectMapper mapper() {
    SimpleModule time = new SimpleModule();
    time.addDeserializer(Duration.class, new JsonDeserializer<>() {
      @Override
      public Duration deserialize(JsonParser parser, DeserializationContext context) throws IOException {
        if (parser.currentToken() != JsonToken.VALUE_STRING) {
          return context.reportInputMismatch(Duration.class, "Duration must be an ISO-8601 string");
        }
        try {
          return Duration.parse(parser.getText());
        } catch (DateTimeException invalid) {
          throw context.weirdStringException(parser.getText(), Duration.class, "Invalid ISO-8601 duration");
        }
      }
    });
    time.addDeserializer(Instant.class, new JsonDeserializer<>() {
      @Override
      public Instant deserialize(JsonParser parser, DeserializationContext context) throws IOException {
        if (parser.currentToken() != JsonToken.VALUE_STRING) {
          return context.reportInputMismatch(Instant.class, "Instant must be an ISO-8601 string");
        }
        try {
          return Instant.parse(parser.getText());
        } catch (DateTimeException invalid) {
          throw context.weirdStringException(parser.getText(), Instant.class, "Invalid ISO-8601 instant");
        }
      }
    });
    return new ObjectMapper().registerModule(time)
        .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
        .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
        .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
        .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES,
                DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES,
                DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES,
                DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS,
                DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
  }
}

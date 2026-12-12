package com.salesforce.multicloudj.iam.ali;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.iam.model.ConditionOperator;
import com.salesforce.multicloudj.iam.model.TrustConfiguration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;

/**
 * Builds the role trust document and compares trust documents.
 *
 * <p>Only the checks that protect against silently widening trust are made locally; RAM rejects
 * malformed principals, unknown operators and oversized documents itself.
 */
final class TrustPolicyBuilder {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final Pattern DIGITS = Pattern.compile("[0-9]+");
  private static final String SERVICE_SUFFIX = ".aliyuncs.com";
  private static final String RAM_PREFIX = "acs:ram::";
  private static final List<String> SET_OPERATOR_PREFIXES =
      List.of("ForAllValues:", "ForAnyValue:");

  private TrustPolicyBuilder() {}

  /**
   * Returns the trust document JSON. Principals and conditions are emitted in sorted order, and
   * duplicate principals are collapsed, so equal inputs always give byte-identical output.
   */
  static String build(Optional<TrustConfiguration> trust, String tenantId) {
    if (trust == null) {
      throw new InvalidArgumentException("trust configuration cannot be null");
    }
    TreeSet<String> ramPrincipals = new TreeSet<>();
    TreeSet<String> servicePrincipals = new TreeSet<>();
    Map<String, Map<String, Object>> conditions = Map.of();
    if (trust.isPresent()) {
      routePrincipals(trust.get().getTrustedPrincipals(), ramPrincipals, servicePrincipals);
      if (trust.get().getConditions() != null) {
        conditions = trust.get().getConditions();
      }
    }
    if (ramPrincipals.isEmpty() && servicePrincipals.isEmpty()) {
      ramPrincipals.add(tenantRoot(tenantId));
    }

    JsonNodeFactory nodes = MAPPER.getNodeFactory();
    ObjectNode statement = nodes.objectNode();
    statement.put("Effect", "Allow");
    statement.put("Action", "sts:AssumeRole");
    ObjectNode principal = statement.putObject("Principal");
    if (!ramPrincipals.isEmpty()) {
      ArrayNode ram = principal.putArray("RAM");
      ramPrincipals.forEach(ram::add);
    }
    if (!servicePrincipals.isEmpty()) {
      ArrayNode service = principal.putArray("Service");
      servicePrincipals.forEach(service::add);
    }
    ObjectNode condition = buildConditions(conditions);
    if (!condition.isEmpty()) {
      statement.set("Condition", condition);
    }

    ObjectNode document = nodes.objectNode();
    document.put("Version", "1");
    document.putArray("Statement").add(statement);
    try {
      return MAPPER.writeValueAsString(document);
    } catch (JsonProcessingException e) {
      throw new InvalidArgumentException("trust document could not be serialized");
    }
  }

  /**
   * True only when both documents parse and are equal as JSON, ignoring object key order and the
   * normalizations RAM applies when storing a trust document: a single principal becomes an array,
   * the {@code acs:ram::} prefix and service names are lowercased.
   */
  static boolean sameDocument(String a, String b) {
    if (a == null || b == null) {
      return false;
    }
    try {
      return canonicalize(MAPPER.readTree(a)).equals(canonicalize(MAPPER.readTree(b)));
    } catch (JsonProcessingException e) {
      return false;
    }
  }

  private static JsonNode canonicalize(JsonNode document) {
    JsonNode statements = document.path("Statement");
    if (statements.isArray()) {
      for (JsonNode statement : statements) {
        JsonNode principal = statement.path("Principal");
        if (principal instanceof ObjectNode principalObject) {
          asArray(principalObject, "RAM", TrustPolicyBuilder::lowercaseRamPrefix);
          asArray(principalObject, "Service", value -> value.toLowerCase(Locale.ROOT));
        }
      }
    }
    return document;
  }

  private static void asArray(
      ObjectNode principal, String field, UnaryOperator<String> normalizer) {
    JsonNode value = principal.get(field);
    if (value == null) {
      return;
    }
    ArrayNode array = MAPPER.getNodeFactory().arrayNode();
    if (value.isArray()) {
      value.forEach(element -> array.add(normalize(element, normalizer)));
    } else {
      array.add(normalize(value, normalizer));
    }
    principal.set(field, array);
  }

  private static JsonNode normalize(JsonNode element, UnaryOperator<String> normalizer) {
    return element.isTextual()
        ? MAPPER.getNodeFactory().textNode(normalizer.apply(element.asText()))
        : element;
  }

  private static void routePrincipals(
      List<String> principals, TreeSet<String> ram, TreeSet<String> service) {
    if (principals == null) {
      return;
    }
    for (String value : principals) {
      if (StringUtils.isBlank(value)) {
        continue;
      }
      if (value.indexOf('*') >= 0) {
        throw new InvalidArgumentException("wildcard trusted principals are not supported");
      }
      if (DIGITS.matcher(value).matches()) {
        ram.add("acs:ram::" + value + ":root");
      } else if (!startsWithRamPrefix(value)
          && value.toLowerCase(Locale.ROOT).endsWith(SERVICE_SUFFIX)) {
        service.add(value.toLowerCase(Locale.ROOT));
      } else {
        ram.add(lowercaseRamPrefix(value));
      }
    }
  }

  /**
   * RAM matches the {@code acs:ram::} prefix case-insensitively and stores it in lowercase, while
   * the rest of the principal stays case-sensitive. Emitting the stored form keeps the upsert
   * comparison stable.
   */
  private static String lowercaseRamPrefix(String principal) {
    return startsWithRamPrefix(principal)
        ? RAM_PREFIX + principal.substring(RAM_PREFIX.length())
        : principal;
  }

  /** A role or user name may itself end in the service suffix, so an ARN is never a service. */
  private static boolean startsWithRamPrefix(String principal) {
    return principal.regionMatches(true, 0, RAM_PREFIX, 0, RAM_PREFIX.length());
  }

  private static String tenantRoot(String tenantId) {
    if (StringUtils.isBlank(tenantId)) {
      throw new InvalidArgumentException("tenantId is required when no trusted principal is given");
    }
    return "acs:ram::" + tenantId + ":root";
  }

  private static ObjectNode buildConditions(Map<String, Map<String, Object>> conditions) {
    TreeMap<String, TreeMap<String, Object>> byOperator = new TreeMap<>();
    for (Map.Entry<String, Map<String, Object>> operator : conditions.entrySet()) {
      String name = operatorName(operator.getKey());
      Map<String, Object> source = operator.getValue();
      if (source == null || source.isEmpty()) {
        throw new InvalidArgumentException("condition operator has no keys");
      }
      TreeMap<String, Object> keys = byOperator.computeIfAbsent(name, k -> new TreeMap<>());
      for (Map.Entry<String, Object> key : source.entrySet()) {
        if (StringUtils.isBlank(key.getKey())) {
          throw new InvalidArgumentException("condition key must not be blank");
        }
        if (keys.containsKey(key.getKey())) {
          throw new InvalidArgumentException("condition key is given more than once");
        }
        keys.put(key.getKey(), key.getValue());
      }
    }
    ObjectNode result = MAPPER.getNodeFactory().objectNode();
    byOperator.forEach(
        (operator, keys) -> {
          ObjectNode keyNode = result.putObject(operator);
          keys.forEach((key, value) -> keyNode.set(key, valueNode(value)));
        });
    return result;
  }

  /**
   * Portable operator names are emitted in RAM's exact spelling; any other name is passed on for
   * RAM to validate. Set operators are refused because over an absent key they are vacuously true,
   * which would let the role be assumed without the condition.
   */
  private static String operatorName(String operator) {
    if (operator == null) {
      throw new InvalidArgumentException("condition operator must not be null");
    }
    String stripped = operator.strip();
    for (String prefix : SET_OPERATOR_PREFIXES) {
      if (stripped.regionMatches(true, 0, prefix, 0, prefix.length())) {
        throw new InvalidArgumentException("set condition operators are not supported");
      }
    }
    for (ConditionOperator known : ConditionOperator.values()) {
      if (known.getValue().equalsIgnoreCase(stripped)) {
        String portable = known.getValue();
        return portable.substring(0, 1).toUpperCase(Locale.ROOT) + portable.substring(1);
      }
    }
    return stripped;
  }

  private static JsonNode valueNode(Object value) {
    try {
      return MAPPER.valueToTree(value);
    } catch (IllegalArgumentException e) {
      throw new InvalidArgumentException("condition value cannot be serialized");
    }
  }
}

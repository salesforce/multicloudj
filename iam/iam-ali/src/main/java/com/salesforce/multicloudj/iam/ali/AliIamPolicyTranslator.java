package com.salesforce.multicloudj.iam.ali;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.iam.model.Action;
import com.salesforce.multicloudj.iam.model.ComputeActions;
import com.salesforce.multicloudj.iam.model.ConditionOperator;
import com.salesforce.multicloudj.iam.model.Effect;
import com.salesforce.multicloudj.iam.model.IamActions;
import com.salesforce.multicloudj.iam.model.PolicyDocument;
import com.salesforce.multicloudj.iam.model.Statement;
import com.salesforce.multicloudj.iam.model.StorageActions;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;

/**
 * Translates a portable {@link PolicyDocument} into a RAM permission policy document.
 *
 * <p>The translation fails closed: any action, condition operator or structure that has no
 * verified RAM equivalent is rejected instead of being approximated, because a dropped or widened
 * element would change who is allowed or denied. {@code storage://} resources are translated to OSS
 * ARNs. {@code acs:} resources are passed through unchanged once they are known to be non-empty and
 * free of whitespace and control characters; their grammar is validated by RAM, not here.
 * Condition values are always emitted as JSON strings.
 *
 * <p>The portable storage object and list actions map to the plain OSS object and list actions, so
 * they cover unversioned requests only. OSS authorizes requests that carry a version id, version
 * listings, tagged uploads and multipart upload cleanup through separate actions. Those are
 * deliberately not mapped: a portable Allow does not grant them and a portable Deny does not block
 * them. A Deny that must also block versioned operations has to use the storage wildcard, which
 * maps to the OSS service wildcard.
 *
 * <p>Each portable compute instance action covers both the single-instance and the batch form of
 * the ECS API, so an Allow also grants the batch form and a Deny blocks both. The create action
 * maps to {@code ecs:CreateInstance}, which is no longer updated, and to {@code ecs:RunInstances},
 * its replacement. Both create actions accept only the {@code *} resource, so a create Allow scoped
 * to an instance ARN matches neither. The ECS documentation does not state how a batch call with
 * several instance IDs is evaluated against per-instance ARNs, so a Deny scoped to one instance may
 * not cover a batch call that includes it alongside others.
 *
 * <p>The portable inline role policy actions map to the calls that make an emulated inline policy:
 * {@code iam:PutRolePolicy} creates, overwrites and attaches it, and {@code iam:GetRolePolicy}
 * reads it and lists the policies attached to the role. The supporting reads and deletes the
 * operations also need are granted separately through the documented permission list and are not
 * part of these sets, so a Deny of these actions does not over-deny identity operations. The RAM
 * actions use different resource types (a role ARN for attaching and listing a role's policies, a
 * policy ARN for the policy actions), so one statement's Resource list must cover both kinds, for
 * example {@code *} or a role ARN together with a policy ARN pattern, for an Allow to work end to
 * end. Attaching lets the holder attach any existing policy to the role, which is a
 * privilege-escalation-class permission comparable to writing an arbitrary inline policy, so an
 * Allow of {@code iam:PutRolePolicy} should be granted sparingly. RAM can also change the
 * effective document of an attached policy through calls these sets do not cover, so a Deny is not
 * a complete block.
 */
final class AliIamPolicyTranslator {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String RAM_POLICY_VERSION = "1";
  private static final String STORAGE_SCHEME = "storage://";
  private static final String OSS_RESOURCE_PREFIX = "acs:oss:*:*:";
  private static final String NATIVE_RESOURCE_PREFIX = "acs:";
  private static final int MAX_ECHOED_CODE_POINTS = 64;

  // A BigDecimal is rendered without an exponent, so a huge scale would expand into an enormous
  // string.
  private static final int MAX_DECIMAL_SCALE = 1000;

  // OSS bucket names are lowercase letters, digits and hyphens; '*' and '?' are kept so that
  // bucket patterns can be written.
  private static final Pattern BUCKET_SEGMENT = Pattern.compile("^[a-z0-9*?-]+$");

  // Rejects keys without a known namespace prefix and keys with characters outside the allowed
  // set. It does not check that a key exists or applies to the action: RAM does not validate key
  // names, so a misspelled key on a Deny that passes this pattern would never match.
  private static final Pattern CONDITION_KEY =
      Pattern.compile("^(acs|sts|oss|ecs|ram|kms|vpc):[A-Za-z0-9:_./-]+$");

  private static final Map<ConditionOperator, String> CONDITION_OPERATORS =
      new EnumMap<>(ConditionOperator.class);

  static {
    CONDITION_OPERATORS.put(ConditionOperator.STRING_EQUALS, "StringEquals");
    CONDITION_OPERATORS.put(ConditionOperator.STRING_NOT_EQUALS, "StringNotEquals");
    CONDITION_OPERATORS.put(ConditionOperator.STRING_LIKE, "StringLike");
    CONDITION_OPERATORS.put(ConditionOperator.STRING_NOT_LIKE, "StringNotLike");
    CONDITION_OPERATORS.put(ConditionOperator.NUMERIC_EQUALS, "NumericEquals");
    CONDITION_OPERATORS.put(ConditionOperator.NUMERIC_NOT_EQUALS, "NumericNotEquals");
    CONDITION_OPERATORS.put(ConditionOperator.NUMERIC_LESS_THAN, "NumericLessThan");
    CONDITION_OPERATORS.put(ConditionOperator.NUMERIC_LESS_THAN_EQUALS, "NumericLessThanEquals");
    CONDITION_OPERATORS.put(ConditionOperator.NUMERIC_GREATER_THAN, "NumericGreaterThan");
    CONDITION_OPERATORS.put(
        ConditionOperator.NUMERIC_GREATER_THAN_EQUALS, "NumericGreaterThanEquals");
    CONDITION_OPERATORS.put(ConditionOperator.DATE_EQUALS, "DateEquals");
    CONDITION_OPERATORS.put(ConditionOperator.DATE_NOT_EQUALS, "DateNotEquals");
    CONDITION_OPERATORS.put(ConditionOperator.DATE_LESS_THAN, "DateLessThan");
    CONDITION_OPERATORS.put(ConditionOperator.DATE_LESS_THAN_EQUALS, "DateLessThanEquals");
    CONDITION_OPERATORS.put(ConditionOperator.DATE_GREATER_THAN, "DateGreaterThan");
    CONDITION_OPERATORS.put(ConditionOperator.DATE_GREATER_THAN_EQUALS, "DateGreaterThanEquals");
    CONDITION_OPERATORS.put(ConditionOperator.BOOL, "Bool");
    CONDITION_OPERATORS.put(ConditionOperator.IP_ADDRESS, "IpAddress");
    CONDITION_OPERATORS.put(ConditionOperator.NOT_IP_ADDRESS, "NotIpAddress");
  }

  private static final Map<Action, List<String>> ACTIONS =
      Map.ofEntries(
          Map.entry(StorageActions.GET_OBJECT, List.of("oss:GetObject")),
          Map.entry(StorageActions.PUT_OBJECT, List.of("oss:PutObject")),
          Map.entry(StorageActions.DELETE_OBJECT, List.of("oss:DeleteObject")),
          Map.entry(StorageActions.LIST_BUCKET, List.of("oss:ListObjects")),
          Map.entry(StorageActions.GET_BUCKET_LOCATION, List.of("oss:GetBucketLocation")),
          Map.entry(StorageActions.CREATE_BUCKET, List.of("oss:PutBucket")),
          Map.entry(StorageActions.DELETE_BUCKET, List.of("oss:DeleteBucket")),
          Map.entry(StorageActions.ALL, List.of("oss:*")),
          Map.entry(
              ComputeActions.CREATE_INSTANCE,
              List.of("ecs:CreateInstance", "ecs:RunInstances")),
          Map.entry(
              ComputeActions.DELETE_INSTANCE,
              List.of("ecs:DeleteInstance", "ecs:DeleteInstances")),
          Map.entry(
              ComputeActions.START_INSTANCE,
              List.of("ecs:StartInstance", "ecs:StartInstances")),
          Map.entry(ComputeActions.STOP_INSTANCE, List.of("ecs:StopInstance", "ecs:StopInstances")),
          Map.entry(ComputeActions.DESCRIBE_INSTANCES, List.of("ecs:DescribeInstances")),
          Map.entry(ComputeActions.GET_INSTANCE, List.of("ecs:DescribeInstanceAttribute")),
          Map.entry(ComputeActions.ALL, List.of("ecs:*")),
          Map.entry(IamActions.ASSUME_ROLE, List.of("sts:AssumeRole")),
          Map.entry(IamActions.CREATE_ROLE, List.of("ram:CreateRole")),
          Map.entry(IamActions.DELETE_ROLE, List.of("ram:DeleteRole")),
          Map.entry(IamActions.GET_ROLE, List.of("ram:GetRole")),
          Map.entry(IamActions.ATTACH_ROLE_POLICY, List.of("ram:AttachPolicyToRole")),
          Map.entry(IamActions.DETACH_ROLE_POLICY, List.of("ram:DetachPolicyFromRole")),
          Map.entry(
              IamActions.PUT_ROLE_POLICY,
              List.of("ram:CreatePolicy", "ram:CreatePolicyVersion", "ram:AttachPolicyToRole")),
          Map.entry(
              IamActions.GET_ROLE_POLICY, List.of("ram:GetPolicy", "ram:ListPoliciesForRole")),
          Map.entry(IamActions.ALL, List.of("ram:*", "sts:AssumeRole")));

  private AliIamPolicyTranslator() {}

  /**
   * Returns the compact RAM policy JSON for the document. Identical input always yields
   * byte-identical output.
   *
   * @throws InvalidArgumentException when any part of the document cannot be represented exactly
   */
  static String translate(PolicyDocument document) {
    if (document == null) {
      throw new InvalidArgumentException("policy document cannot be null");
    }
    String version = document.getVersion();
    if (version != null && !version.isBlank() && !RAM_POLICY_VERSION.equals(version)) {
      throw new InvalidArgumentException("unsupported policy version: " + safe(version));
    }
    List<Statement> statements = document.getStatements();
    if (statements == null || statements.isEmpty()) {
      throw new InvalidArgumentException("policy must contain at least one statement");
    }

    JsonNodeFactory nodes = MAPPER.getNodeFactory();
    ObjectNode root = nodes.objectNode();
    root.put("Version", RAM_POLICY_VERSION);
    ArrayNode statementNodes = root.putArray("Statement");
    for (Statement statement : statements) {
      statementNodes.add(translateStatement(statement, nodes));
    }
    try {
      return MAPPER.writeValueAsString(root);
    } catch (JsonProcessingException e) {
      throw new InvalidArgumentException("policy document cannot be serialized");
    }
  }

  private static ObjectNode translateStatement(Statement statement, JsonNodeFactory nodes) {
    if (statement == null) {
      throw new InvalidArgumentException("policy statement cannot be null");
    }
    if (statement.getPrincipals() != null && !statement.getPrincipals().isEmpty()) {
      throw new InvalidArgumentException(
          "principals are not supported in a permission policy statement");
    }
    Effect effect = statement.getEffect();
    if (effect == null) {
      throw new InvalidArgumentException("statement effect is required");
    }
    List<Action> actions = statement.getActions();
    if (actions == null || actions.isEmpty()) {
      throw new InvalidArgumentException("statement must contain at least one action");
    }
    List<String> resources = statement.getResources();
    if (resources == null || resources.isEmpty()) {
      throw new InvalidArgumentException("statement must contain at least one resource");
    }

    ObjectNode node = nodes.objectNode();
    node.put("Effect", effect == Effect.ALLOW ? "Allow" : "Deny");
    ArrayNode actionNodes = node.putArray("Action");
    Set<String> nativeActions = new LinkedHashSet<>();
    for (Action action : actions) {
      nativeActions.addAll(translateAction(action));
    }
    nativeActions.forEach(actionNodes::add);
    ArrayNode resourceNodes = node.putArray("Resource");
    for (String resource : resources) {
      resourceNodes.add(translateResource(resource));
    }
    Map<ConditionOperator, Map<String, Object>> conditions = statement.getConditions();
    if (conditions != null && !conditions.isEmpty()) {
      node.set("Condition", translateConditions(conditions, nodes));
    }
    return node;
  }

  /**
   * Operators are emitted in {@link ConditionOperator} declaration order and keys in sorted order
   * so that map iteration order never affects the output.
   */
  private static ObjectNode translateConditions(
      Map<ConditionOperator, Map<String, Object>> conditions, JsonNodeFactory nodes) {
    Map<ConditionOperator, Map<String, Object>> byOperator =
        new EnumMap<>(ConditionOperator.class);
    for (Map.Entry<ConditionOperator, Map<String, Object>> entry : conditions.entrySet()) {
      if (entry.getKey() == null) {
        throw new InvalidArgumentException("condition operator cannot be null");
      }
      byOperator.put(entry.getKey(), entry.getValue());
    }
    ObjectNode result = nodes.objectNode();
    byOperator.forEach(
        (operator, keys) -> {
          String name = CONDITION_OPERATORS.get(operator);
          if (name == null) {
            throw new InvalidArgumentException(
                "unsupported condition operator: " + safe(String.valueOf(operator)));
          }
          if (keys == null || keys.isEmpty()) {
            throw new InvalidArgumentException("condition operator has no keys: " + safe(name));
          }
          Map<String, Object> sorted = new TreeMap<>();
          for (Map.Entry<String, Object> key : keys.entrySet()) {
            if (key.getKey() == null) {
              throw new InvalidArgumentException("condition key cannot be null");
            }
            sorted.put(key.getKey(), key.getValue());
          }
          ObjectNode keyNodes = result.putObject(name);
          sorted.forEach(
              (key, value) -> keyNodes.set(validKey(key), conditionValue(nodes, key, value)));
        });
    return result;
  }

  private static String validKey(String key) {
    if (!CONDITION_KEY.matcher(key).matches()) {
      throw new InvalidArgumentException("unsupported condition key: " + safe(key));
    }
    return key;
  }

  /**
   * Every accepted scalar is emitted as a JSON string, because RAM rejects JSON booleans and
   * numbers in condition values. Lists keep their given order. Sets have no order of their own, so
   * their elements are de-duplicated and sorted by rendered string to keep the output
   * deterministic.
   */
  private static JsonNode conditionValue(JsonNodeFactory nodes, String key, Object value) {
    if (value instanceof List<?> || value instanceof Set<?>) {
      Iterable<?> values = (Iterable<?>) value;
      Collection<JsonNode> elements = value instanceof Set<?> ? sortedUnique() : new ArrayList<>();
      values.forEach(element -> elements.add(scalarNode(nodes, key, element)));
      if (elements.isEmpty()) {
        throw new InvalidArgumentException("condition values cannot be empty: " + safe(key));
      }
      ArrayNode array = nodes.arrayNode();
      elements.forEach(array::add);
      return array;
    }
    return scalarNode(nodes, key, value);
  }

  private static Collection<JsonNode> sortedUnique() {
    return new TreeSet<>(Comparator.comparing(JsonNode::textValue));
  }

  private static JsonNode scalarNode(JsonNodeFactory nodes, String key, Object value) {
    return nodes.textNode(renderScalar(key, value));
  }

  private static String renderScalar(String key, Object value) {
    if (value instanceof String || value instanceof Character || value instanceof Boolean) {
      return value.toString();
    }
    if (value instanceof Byte
        || value instanceof Short
        || value instanceof Integer
        || value instanceof Long
        || value instanceof BigInteger) {
      return value.toString();
    }
    if (value instanceof BigDecimal number
        && Math.abs((long) number.scale()) <= MAX_DECIMAL_SCALE) {
      return number.toPlainString();
    }
    if (value instanceof Float number && Float.isFinite(number)) {
      return new BigDecimal(String.valueOf(number)).toPlainString();
    }
    if (value instanceof Double number && Double.isFinite(number)) {
      return new BigDecimal(String.valueOf(number)).toPlainString();
    }
    throw new InvalidArgumentException("unsupported condition value for key: " + safe(key));
  }

  private static List<String> translateAction(Action action) {
    if (action == null) {
      throw new InvalidArgumentException("action cannot be null");
    }
    List<String> nativeActions = ACTIONS.get(action);
    if (nativeActions == null) {
      throw new InvalidArgumentException("unsupported action: " + safe(action.toActionString()));
    }
    return nativeActions;
  }

  private static String translateResource(String resource) {
    if (resource == null || resource.isBlank()) {
      throw new InvalidArgumentException("resource cannot be null or blank");
    }
    if ("*".equals(resource)) {
      return resource;
    }
    if (resource.startsWith(NATIVE_RESOURCE_PREFIX)) {
      if (resource.length() == NATIVE_RESOURCE_PREFIX.length() || hasUnsafeCodePoint(resource)) {
        throw new InvalidArgumentException("malformed resource: " + safe(resource));
      }
      return resource;
    }
    if (resource.startsWith(STORAGE_SCHEME)) {
      String path = resource.substring(STORAGE_SCHEME.length());
      if (hasUnsafeCodePoint(path) || path.indexOf('\\') >= 0 || !validStoragePath(path)) {
        throw new InvalidArgumentException("malformed storage resource: " + safe(resource));
      }
      return OSS_RESOURCE_PREFIX + path;
    }
    throw new InvalidArgumentException("unsupported resource: " + safe(resource));
  }

  /**
   * A bucket, optionally followed by a non-empty key. Keys may contain empty segments and end in a
   * slash, but a {@code .} or {@code ..} segment is rejected because it cannot match a real key
   * as intended.
   */
  private static boolean validStoragePath(String path) {
    int slash = path.indexOf('/');
    String bucket = slash < 0 ? path : path.substring(0, slash);
    if (!BUCKET_SEGMENT.matcher(bucket).matches()) {
      return false;
    }
    if (slash < 0) {
      return true;
    }
    String key = path.substring(slash + 1);
    if (key.isEmpty()) {
      return false;
    }
    for (String segment : key.split("/", -1)) {
      if (segment.equals(".") || segment.equals("..")) {
        return false;
      }
    }
    return true;
  }

  private static boolean hasUnsafeCodePoint(String value) {
    return value.codePoints().anyMatch(AliIamPolicyTranslator::isUnsafe);
  }

  /**
   * Whitespace, control, format, private-use, unassigned and unpaired surrogate code points. They
   * are invisible or ambiguous in a policy and would never match what the author meant. Whether a
   * code point is unassigned follows the running JDK's Unicode tables, so a character assigned in a
   * newer Unicode version can be rejected on an older JDK; that only rejects input and never widens
   * a grant.
   */
  private static boolean isUnsafe(int codePoint) {
    if (Character.isWhitespace(codePoint)
        || Character.isSpaceChar(codePoint)
        || Character.isISOControl(codePoint)
        || codePoint == '\u180e') {
      return true;
    }
    return switch (Character.getType(codePoint)) {
      case Character.FORMAT, Character.UNASSIGNED, Character.PRIVATE_USE, Character.SURROGATE ->
          true;
      default -> false;
    };
  }

  /** Echoes user input in an error message with unsafe code points replaced and length capped. */
  private static String safe(String value) {
    if (value == null) {
      return "null";
    }
    StringBuilder out = new StringBuilder();
    int[] codePoints = value.codePoints().toArray();
    int shown = Math.min(codePoints.length, MAX_ECHOED_CODE_POINTS);
    for (int i = 0; i < shown; i++) {
      out.appendCodePoint(isUnsafe(codePoints[i]) ? '?' : codePoints[i]);
    }
    if (codePoints.length > shown) {
      out.append("...");
    }
    return out.toString();
  }
}

package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.iam.model.Action;
import com.salesforce.multicloudj.iam.model.ComputeActions;
import com.salesforce.multicloudj.iam.model.ConditionOperator;
import com.salesforce.multicloudj.iam.model.Effect;
import com.salesforce.multicloudj.iam.model.IamActions;
import com.salesforce.multicloudj.iam.model.PolicyDocument;
import com.salesforce.multicloudj.iam.model.Statement;
import com.salesforce.multicloudj.iam.model.StorageActions;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class AliIamPolicyTranslatorTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String EMOJI = Character.toString(0x1F600);

  private static Statement.StatementBuilder allow(String action, String resource) {
    return Statement.builder().effect(Effect.ALLOW).action(Action.of(action)).resource(resource);
  }

  private static PolicyDocument doc(Statement... statements) {
    PolicyDocument.PolicyDocumentBuilder builder = PolicyDocument.builder();
    for (Statement s : statements) {
      builder.statement(s);
    }
    return builder.build();
  }

  private static JsonNode translate(Statement... statements) throws Exception {
    return MAPPER.readTree(AliIamPolicyTranslator.translate(doc(statements)));
  }

  private static List<String> texts(Iterator<String> names) {
    List<String> values = new ArrayList<>();
    names.forEachRemaining(values::add);
    return values;
  }

  private static List<String> texts(JsonNode array) {
    List<String> values = new ArrayList<>();
    array.forEach(n -> values.add(n.asText()));
    return values;
  }

  static Stream<Arguments> actionRows() {
    return Stream.of(
        Arguments.of("storage:GetObject", "oss:GetObject"),
        Arguments.of("storage:PutObject", "oss:PutObject"),
        Arguments.of("storage:DeleteObject", "oss:DeleteObject"),
        Arguments.of("storage:ListBucket", "oss:ListObjects"),
        Arguments.of("storage:GetBucketLocation", "oss:GetBucketLocation"),
        Arguments.of("storage:CreateBucket", "oss:PutBucket"),
        Arguments.of("storage:DeleteBucket", "oss:DeleteBucket"),
        Arguments.of("storage:*", "oss:*"),
        Arguments.of("compute:CreateInstance", "ecs:CreateInstance,ecs:RunInstances"),
        Arguments.of("compute:DeleteInstance", "ecs:DeleteInstance,ecs:DeleteInstances"),
        Arguments.of("compute:StartInstance", "ecs:StartInstance,ecs:StartInstances"),
        Arguments.of("compute:StopInstance", "ecs:StopInstance,ecs:StopInstances"),
        Arguments.of("compute:DescribeInstances", "ecs:DescribeInstances"),
        Arguments.of("compute:GetInstance", "ecs:DescribeInstanceAttribute"),
        Arguments.of("compute:*", "ecs:*"),
        Arguments.of("iam:AssumeRole", "sts:AssumeRole"),
        Arguments.of("iam:CreateRole", "ram:CreateRole"),
        Arguments.of("iam:DeleteRole", "ram:DeleteRole"),
        Arguments.of("iam:GetRole", "ram:GetRole"),
        Arguments.of("iam:AttachRolePolicy", "ram:AttachPolicyToRole"),
        Arguments.of("iam:DetachRolePolicy", "ram:DetachPolicyFromRole"),
        Arguments.of(
            "iam:PutRolePolicy", "ram:CreatePolicy,ram:CreatePolicyVersion,ram:AttachPolicyToRole"),
        Arguments.of("iam:GetRolePolicy", "ram:GetPolicy,ram:ListPoliciesForRole"),
        Arguments.of("iam:*", "ram:*,sts:AssumeRole"));
  }

  @ParameterizedTest
  @MethodSource("actionRows")
  void translatesEachAction(String portable, String expected) throws Exception {
    for (Effect effect : Effect.values()) {
      Statement statement =
          Statement.builder().effect(effect).action(Action.of(portable)).resource("*").build();
      JsonNode actions = translate(statement).at("/Statement/0/Action");
      assertEquals(expected, String.join(",", texts(actions)));
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "iam:ListRolePolicies",
        "iam:DeleteRolePolicy",
        "iam:PutUserPolicy",
        "compute:RunInstances",
        "compute:DeleteInstances",
        "storage:Get*",
        "storage:getobject",
        "database:*",
        "kms:Decrypt"
      })
  void rejectsActionsWithoutVerifiedEquivalent(String portable) {
    assertThrows(
        InvalidArgumentException.class,
        () -> AliIamPolicyTranslator.translate(doc(allow(portable, "*").build())));
  }

  @Test
  void rejectsStatementWhenAnyActionIsUnsupported() {
    Statement statement =
        allow("storage:GetObject", "*").action(Action.of("kms:Decrypt")).build();
    assertThrows(
        InvalidArgumentException.class, () -> AliIamPolicyTranslator.translate(doc(statement)));
  }

  static Stream<Arguments> resourceRows() {
    return Stream.of(
        Arguments.of("*", "*"),
        Arguments.of("storage://bucket", "acs:oss:*:*:bucket"),
        Arguments.of("storage://bucket/key", "acs:oss:*:*:bucket/key"),
        Arguments.of("storage://bucket/dir/*", "acs:oss:*:*:bucket/dir/*"),
        Arguments.of("storage://b/dir//x", "acs:oss:*:*:b/dir//x"),
        Arguments.of("storage://b//k", "acs:oss:*:*:b//k"),
        Arguments.of("storage://b/dir/", "acs:oss:*:*:b/dir/"),
        Arguments.of("storage://my-bucket*/k", "acs:oss:*:*:my-bucket*/k"),
        Arguments.of("storage://b?cket/k", "acs:oss:*:*:b?cket/k"),
        Arguments.of("storage://b/k%20x", "acs:oss:*:*:b/k%20x"),
        Arguments.of("storage://b/" + EMOJI, "acs:oss:*:*:b/" + EMOJI),
        Arguments.of("acs:oss:*:*:bucket/key", "acs:oss:*:*:bucket/key"),
        Arguments.of("acs:ram::123:role/r", "acs:ram::123:role/r"));
  }

  @ParameterizedTest
  @MethodSource("resourceRows")
  void translatesEachResourceForm(String portable, String expected) throws Exception {
    JsonNode resources =
        translate(allow("storage:GetObject", portable).build()).at("/Statement/0/Resource");
    assertEquals(1, resources.size());
    assertEquals(expected, resources.get(0).asText());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "storage://",
        "storage:///key",
        "storage://bucket/",
        "storage://b/k ",
        "storage://b\\k",
        "storage://b/dir\\k",
        "storage://./k",
        "storage://../k",
        "storage://b/../k",
        "storage://b/./k",
        "storage://b/dir/..",
        "storage://Bucket/k",
        "storage://my_bucket/k",
        "storage://my%20bucket/k",
        "storage://b/k k",
        "storage://b/k\n",
        "storage://b/\tk",
        "storage://b/k\u00a0",
        "storage://b\u2003/k",
        "acs:",
        "acs:oss:*:*:b k",
        "acs:oss:*:*:b\nk",
        "acs:oss:*:*:b\u00a0",
        "unknown-scheme://bucket",
        "other://bucket",
        "bucket/key",
        "ACS:oss:*:*:bucket"
      })
  void rejectsMalformedOrForeignResources(String resource) {
    assertThrows(
        InvalidArgumentException.class,
        () ->
            AliIamPolicyTranslator.translate(doc(allow("storage:GetObject", resource).build())));
  }

  @Test
  void rejectsStatementWithoutResourcesInsteadOfDefaultingToWildcard() {
    Statement statement =
        Statement.builder().effect(Effect.ALLOW).action(Action.of("storage:GetObject")).build();
    assertThrows(
        InvalidArgumentException.class, () -> AliIamPolicyTranslator.translate(doc(statement)));
  }

  @Test
  void rejectsStatementWhoseOnlyResourceIsBlank() {
    Statement statement = allow("storage:GetObject", "  ").build();
    assertThrows(
        InvalidArgumentException.class, () -> AliIamPolicyTranslator.translate(doc(statement)));
  }

  @Test
  void rejectsPrincipalsRatherThanDroppingThem() {
    Statement statement = allow("storage:GetObject", "*").principal("acs:ram::1:root").build();
    assertThrows(
        InvalidArgumentException.class, () -> AliIamPolicyTranslator.translate(doc(statement)));
  }

  @Test
  void preservesDenyEffect() throws Exception {
    Statement deny =
        Statement.builder()
            .effect(Effect.DENY)
            .action(Action.of("storage:DeleteObject"))
            .resource("storage://bucket/*")
            .build();
    JsonNode statement = translate(deny).at("/Statement/0");
    assertEquals("Deny", statement.get("Effect").asText());
    assertEquals("oss:DeleteObject", statement.at("/Action/0").asText());
  }

  @Test
  void rejectsNullDocument() {
    assertThrows(InvalidArgumentException.class, () -> AliIamPolicyTranslator.translate(null));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "  ", "1"})
  void acceptsBlankAndRamVersion(String version) throws Exception {
    PolicyDocument document =
        PolicyDocument.builder()
            .version(version)
            .statement(allow("storage:*", "*").build())
            .build();
    assertEquals(
        "1", MAPPER.readTree(AliIamPolicyTranslator.translate(document)).get("Version").asText());
  }

  @Test
  void acceptsNullVersion() throws Exception {
    assertEquals("1", translate(allow("storage:*", "*").build()).get("Version").asText());
  }

  @ParameterizedTest
  @ValueSource(strings = {"2012-10-17", "2", "1.0"})
  void rejectsOtherVersions(String version) {
    PolicyDocument document =
        PolicyDocument.builder()
            .version(version)
            .statement(allow("storage:*", "*").build())
            .build();
    assertThrows(
        InvalidArgumentException.class, () -> AliIamPolicyTranslator.translate(document));
  }

  @Test
  void preservesStatementActionAndResourceOrderAndAlwaysEmitsArrays() throws Exception {
    Statement first =
        allow("storage:PutObject", "storage://b/one")
            .action(Action.of("storage:GetObject"))
            .resource("storage://b/two")
            .build();
    Statement second =
        Statement.builder()
            .effect(Effect.DENY)
            .action(Action.of("iam:DeleteRole"))
            .resource("*")
            .build();
    JsonNode root = translate(first, second);

    assertEquals(2, root.get("Statement").size());
    assertEquals("Allow", root.at("/Statement/0/Effect").asText());
    assertEquals("oss:PutObject", root.at("/Statement/0/Action/0").asText());
    assertEquals("oss:GetObject", root.at("/Statement/0/Action/1").asText());
    assertEquals("acs:oss:*:*:b/one", root.at("/Statement/0/Resource/0").asText());
    assertEquals("acs:oss:*:*:b/two", root.at("/Statement/0/Resource/1").asText());
    assertEquals("Deny", root.at("/Statement/1/Effect").asText());
    assertEquals(true, root.at("/Statement/1/Action").isArray());
    assertEquals(true, root.at("/Statement/1/Resource").isArray());
  }

  @Test
  void emitsFixedFieldOrderAndNoSidInCompactForm() {
    Statement statement =
        Statement.builder()
            .sid("MySid")
            .effect(Effect.ALLOW)
            .action(Action.of("storage:GetObject"))
            .resource("storage://bucket/key")
            .build();
    assertEquals(
        "{\"Version\":\"1\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"oss:GetObject\"],"
            + "\"Resource\":[\"acs:oss:*:*:bucket/key\"]}]}",
        AliIamPolicyTranslator.translate(doc(statement)));
  }

  @Test
  void producesIdenticalBytesForIdenticalInput() {
    String first =
        AliIamPolicyTranslator.translate(doc(allow("storage:*", "storage://b").build()));
    String second =
        AliIamPolicyTranslator.translate(doc(allow("storage:*", "storage://b").build()));
    assertEquals(first, second);
  }

  @Test
  void deduplicatesNativeActionsKeepingFirstSeenOrder() throws Exception {
    Statement statement =
        allow("compute:StopInstance", "*")
            .action(Action.of("compute:StopInstance"))
            .action(Action.of("compute:StartInstance"))
            .action(Action.of("compute:*"))
            .action(Action.of("compute:StartInstance"))
            .build();
    assertEquals(
        List.of(
            "ecs:StopInstance",
            "ecs:StopInstances",
            "ecs:StartInstance",
            "ecs:StartInstances",
            "ecs:*"),
        texts(translate(statement).at("/Statement/0/Action")));
  }

  @Test
  void mixedExpandedAndSingleActionsKeepStatementOrder() throws Exception {
    Statement statement =
        allow("compute:GetInstance", "*")
            .action(Action.of("compute:DeleteInstance"))
            .action(Action.of("storage:GetObject"))
            .build();
    assertEquals(
        List.of(
            "ecs:DescribeInstanceAttribute",
            "ecs:DeleteInstance",
            "ecs:DeleteInstances",
            "oss:GetObject"),
        texts(translate(statement).at("/Statement/0/Action")));
  }

  @Test
  void denyOfExpandedActionKeepsBothForms() throws Exception {
    Statement deny =
        Statement.builder()
            .effect(Effect.DENY)
            .action(Action.of("compute:CreateInstance"))
            .resource("*")
            .build();
    JsonNode statement = translate(deny).at("/Statement/0");
    assertEquals("Deny", statement.get("Effect").asText());
    assertEquals(
        List.of("ecs:CreateInstance", "ecs:RunInstances"), texts(statement.get("Action")));
  }

  @Test
  void expandedOutputIsByteIdenticalAcrossRuns() {
    Statement statement = allow("compute:StartInstance", "*").build();
    assertEquals(
        AliIamPolicyTranslator.translate(doc(statement)),
        AliIamPolicyTranslator.translate(doc(statement)));
  }

  @Test
  void bucketLocationActionAcceptsBucketResourceForAllowAndDeny() throws Exception {
    for (Effect effect : Effect.values()) {
      Statement statement =
          Statement.builder()
              .effect(effect)
              .action(Action.of("storage:GetBucketLocation"))
              .resource("storage://bucket")
              .build();
      JsonNode node = translate(statement).at("/Statement/0");
      assertEquals(List.of("oss:GetBucketLocation"), texts(node.get("Action")));
      assertEquals(List.of("acs:oss:*:*:bucket"), texts(node.get("Resource")));
    }
  }

  private static Statement withCondition(
      Effect effect, ConditionOperator op, String key, Object v) {
    return Statement.builder()
        .effect(effect)
        .action(Action.of("storage:GetObject"))
        .resource("*")
        .condition(op, key, v)
        .build();
  }

  private static JsonNode conditionOf(Statement statement) throws Exception {
    return translate(statement).at("/Statement/0/Condition");
  }

  static Stream<Arguments> operatorRows() {
    return Stream.of(
        Arguments.of(ConditionOperator.STRING_EQUALS, "StringEquals"),
        Arguments.of(ConditionOperator.STRING_NOT_EQUALS, "StringNotEquals"),
        Arguments.of(ConditionOperator.STRING_LIKE, "StringLike"),
        Arguments.of(ConditionOperator.STRING_NOT_LIKE, "StringNotLike"),
        Arguments.of(ConditionOperator.NUMERIC_EQUALS, "NumericEquals"),
        Arguments.of(ConditionOperator.NUMERIC_NOT_EQUALS, "NumericNotEquals"),
        Arguments.of(ConditionOperator.NUMERIC_LESS_THAN, "NumericLessThan"),
        Arguments.of(ConditionOperator.NUMERIC_LESS_THAN_EQUALS, "NumericLessThanEquals"),
        Arguments.of(ConditionOperator.NUMERIC_GREATER_THAN, "NumericGreaterThan"),
        Arguments.of(ConditionOperator.NUMERIC_GREATER_THAN_EQUALS, "NumericGreaterThanEquals"),
        Arguments.of(ConditionOperator.DATE_EQUALS, "DateEquals"),
        Arguments.of(ConditionOperator.DATE_NOT_EQUALS, "DateNotEquals"),
        Arguments.of(ConditionOperator.DATE_LESS_THAN, "DateLessThan"),
        Arguments.of(ConditionOperator.DATE_LESS_THAN_EQUALS, "DateLessThanEquals"),
        Arguments.of(ConditionOperator.DATE_GREATER_THAN, "DateGreaterThan"),
        Arguments.of(ConditionOperator.DATE_GREATER_THAN_EQUALS, "DateGreaterThanEquals"),
        Arguments.of(ConditionOperator.BOOL, "Bool"),
        Arguments.of(ConditionOperator.IP_ADDRESS, "IpAddress"),
        Arguments.of(ConditionOperator.NOT_IP_ADDRESS, "NotIpAddress"));
  }

  @ParameterizedTest
  @MethodSource("operatorRows")
  void translatesEachConditionOperatorForAllowAndDeny(ConditionOperator op, String expected)
      throws Exception {
    for (Effect effect : Effect.values()) {
      JsonNode condition = conditionOf(withCondition(effect, op, "acs:SourceIp", "v"));
      assertEquals(List.of(expected), texts(condition.fieldNames()));
      assertEquals("v", condition.at("/" + expected + "/acs:SourceIp").asText());
    }
  }

  @Test
  void everyConditionOperatorIsTranslated() {
    Set<ConditionOperator> covered =
        operatorRows()
            .map(row -> (ConditionOperator) row.get()[0])
            .collect(Collectors.toCollection(() -> EnumSet.noneOf(ConditionOperator.class)));
    assertEquals(EnumSet.allOf(ConditionOperator.class), covered);
  }

  @Test
  void emitsScalarAndListValuesAsStrings() throws Exception {
    Statement statement =
        allow("storage:GetObject", "*")
            .condition(ConditionOperator.STRING_EQUALS, "oss:Prefix", "a")
            .condition(ConditionOperator.STRING_EQUALS, "oss:Delimiter", List.of("/", "-"))
            .condition(ConditionOperator.BOOL, "acs:SecureTransport", true)
            .condition(ConditionOperator.NUMERIC_EQUALS, "kms:Days", 10)
            .condition(ConditionOperator.NUMERIC_LESS_THAN, "kms:Ratio", 1.5)
            .build();
    JsonNode condition = conditionOf(statement);
    assertEquals("a", condition.at("/StringEquals/oss:Prefix").asText());
    assertEquals(List.of("/", "-"), texts(condition.at("/StringEquals/oss:Delimiter")));
    assertEquals("true", condition.at("/Bool/acs:SecureTransport").textValue());
    assertEquals("10", condition.at("/NumericEquals/kms:Days").textValue());
    assertEquals("1.5", condition.at("/NumericLessThan/kms:Ratio").textValue());
  }

  @Test
  void emitsNoConditionWhenThereAreNone() throws Exception {
    JsonNode statement = translate(allow("storage:*", "*").build()).at("/Statement/0");
    assertEquals(false, statement.has("Condition"));
  }

  @Test
  void conditionFollowsResourceInFieldOrder() {
    String json =
        AliIamPolicyTranslator.translate(
            doc(withCondition(Effect.DENY, ConditionOperator.BOOL, "acs:SecureTransport", false)));
    assertEquals(
        "{\"Version\":\"1\",\"Statement\":[{\"Effect\":\"Deny\",\"Action\":[\"oss:GetObject\"],"
            + "\"Resource\":[\"*\"],\"Condition\":"
            + "{\"Bool\":{\"acs:SecureTransport\":\"false\"}}}]}",
        json);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "storage:prefix",
        "prefix",
        "oss:",
        ":Prefix",
        "foo:SourceIp",
        "ACS:SourceIp",
        "VPC:VPC",
        "vpcx:VPC",
        "acs:Source Ip",
        "acs:Source\"Ip",
        ""
      })
  void rejectsNonNamespacedOrMalformedKeysForAllowAndDeny(String key) {
    for (Effect effect : Effect.values()) {
      Statement statement = withCondition(effect, ConditionOperator.STRING_EQUALS, key, "v");
      assertThrows(
          InvalidArgumentException.class,
          () -> AliIamPolicyTranslator.translate(doc(statement)));
    }
  }

  @Test
  void acceptsDocumentedVpcConditionKeysForAllowAndDeny() {
    for (Effect effect : Effect.values()) {
      Statement statement =
          Statement.builder()
              .effect(effect)
              .action(Action.of("compute:CreateInstance"))
              .resource("*")
              .condition(ConditionOperator.STRING_EQUALS, "vpc:VPC", "vpc-1")
              .condition(ConditionOperator.BOOL, "vpc:IsDefaultVSwitch", false)
              .condition(ConditionOperator.BOOL, "vpc:IsDefaultVpc", false)
              .condition(ConditionOperator.BOOL, "vpc:CreateDefaultVpc", true)
              .build();
      assertEquals(
          "{\"Version\":\"1\",\"Statement\":[{\"Effect\":\""
              + (effect == Effect.ALLOW ? "Allow" : "Deny")
              + "\",\"Action\":[\"ecs:CreateInstance\",\"ecs:RunInstances\"],"
              + "\"Resource\":[\"*\"],\"Condition\":{\"StringEquals\":{\"vpc:VPC\":\"vpc-1\"},"
              + "\"Bool\":{\"vpc:CreateDefaultVpc\":\"true\",\"vpc:IsDefaultVSwitch\":\"false\","
              + "\"vpc:IsDefaultVpc\":\"false\"}}}]}",
          AliIamPolicyTranslator.translate(doc(statement)));
    }
  }

  @Test
  void vpcActionsRemainUnsupported() {
    assertThrows(
        InvalidArgumentException.class,
        () ->
            AliIamPolicyTranslator.translate(doc(allow("vpc:DescribeVpcs", "*").build())));
  }

  @Test
  void rejectsMapNestedListAndEmptyAndNullValues() {
    List<Object> values =
        Arrays.asList(
            Map.of("a", "b"), List.of(List.of("x")), List.of(), new ArrayList<>(List.of()),
            Double.NaN, Double.POSITIVE_INFINITY, new Object[] {"x"});
    for (Object value : values) {
      Statement statement =
          withCondition(Effect.DENY, ConditionOperator.STRING_EQUALS, "oss:Prefix", value);
      assertThrows(
          InvalidArgumentException.class,
          () -> AliIamPolicyTranslator.translate(doc(statement)));
    }
  }

  @Test
  void rejectsNullElementInsideValueList() {
    Statement statement =
        withCondition(
            Effect.DENY,
            ConditionOperator.STRING_EQUALS,
            "oss:Prefix",
            Arrays.asList("a", null));
    assertThrows(
        InvalidArgumentException.class, () -> AliIamPolicyTranslator.translate(doc(statement)));
  }

  @Test
  void rejectsNullOperatorAndNullKeyAndEmptyKeyMap() {
    Map<ConditionOperator, Map<String, Object>> nullOperator = new HashMap<>();
    nullOperator.put(null, Map.of("oss:Prefix", "a"));
    Map<ConditionOperator, Map<String, Object>> nullKey = new HashMap<>();
    Map<String, Object> keys = new HashMap<>();
    keys.put(null, "a");
    nullKey.put(ConditionOperator.STRING_EQUALS, keys);
    Map<ConditionOperator, Map<String, Object>> noKeys =
        Map.of(ConditionOperator.STRING_EQUALS, Map.of());
    for (Map<ConditionOperator, Map<String, Object>> conditions :
        List.of(nullOperator, nullKey, noKeys)) {
      Statement statement =
          Statement.builder()
              .effect(Effect.DENY)
              .action(Action.of("storage:GetObject"))
              .resource("*")
              .conditions(conditions)
              .build();
      assertThrows(
          InvalidArgumentException.class,
          () -> AliIamPolicyTranslator.translate(doc(statement)));
    }
  }

  @Test
  void conditionBytesDoNotDependOnInsertionOrder() {
    List<Object[]> entries =
        List.of(
            new Object[] {ConditionOperator.IP_ADDRESS, "acs:SourceIp", "1.2.3.4"},
            new Object[] {ConditionOperator.BOOL, "acs:SecureTransport", true},
            new Object[] {ConditionOperator.STRING_EQUALS, "oss:Prefix", "p"},
            new Object[] {ConditionOperator.STRING_EQUALS, "acs:Region", "r"},
            new Object[] {ConditionOperator.STRING_EQUALS, "oss:Delimiter", "/"});
    String expected = null;
    for (int seed = 0; seed < 20; seed++) {
      List<Object[]> shuffled = new ArrayList<>(entries);
      Collections.shuffle(shuffled, new Random(seed));
      Map<ConditionOperator, Map<String, Object>> conditions = new LinkedHashMap<>();
      for (Object[] e : shuffled) {
        conditions
            .computeIfAbsent((ConditionOperator) e[0], k -> new LinkedHashMap<>())
            .put((String) e[1], e[2]);
      }
      Statement statement =
          Statement.builder()
              .effect(Effect.ALLOW)
              .action(Action.of("storage:GetObject"))
              .resource("*")
              .conditions(conditions)
              .build();
      String json = AliIamPolicyTranslator.translate(doc(statement));
      if (expected == null) {
        expected = json;
      }
      assertEquals(expected, json);
    }
    assertEquals(
        "{\"Version\":\"1\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"oss:GetObject\"],"
            + "\"Resource\":[\"*\"],\"Condition\":{\"StringEquals\":{\"acs:Region\":\"r\","
            + "\"oss:Delimiter\":\"/\",\"oss:Prefix\":\"p\"},"
            + "\"Bool\":{\"acs:SecureTransport\":\"true\"},"
            + "\"IpAddress\":{\"acs:SourceIp\":\"1.2.3.4\"}}}]}",
        expected);
  }

  @Test
  void iamWildcardCoversAssumeRoleWithoutDuplicates() throws Exception {
    Statement wildcardFirst =
        allow("iam:*", "*").action(Action.of("iam:AssumeRole")).build();
    Statement assumeFirst = allow("iam:AssumeRole", "*").action(Action.of("iam:*")).build();
    assertEquals(
        List.of("ram:*", "sts:AssumeRole"),
        texts(translate(wildcardFirst).at("/Statement/0/Action")));
    assertEquals(
        List.of("sts:AssumeRole", "ram:*"),
        texts(translate(assumeFirst).at("/Statement/0/Action")));
  }

  @Test
  void rejectsWholeDocumentWhenALaterStatementIsInvalid() {
    Statement valid = allow("storage:GetObject", "storage://bucket/key").build();
    Statement invalid = allow("storage:GetObject", "storage://bucket/ key").build();
    assertThrows(
        InvalidArgumentException.class,
        () -> AliIamPolicyTranslator.translate(doc(valid, invalid)));
  }

  @Test
  void setValuesAreEmittedInDeterministicOrder() throws Exception {
    List<String> collidingHashes = List.of("Aa", "BB", "AaAa", "BBBB");
    List<String> reversed = new ArrayList<>(collidingHashes);
    Collections.reverse(reversed);
    String first = setConditionJson(new LinkedHashSet<>(collidingHashes));
    String second = setConditionJson(new LinkedHashSet<>(reversed));
    assertEquals(first, second);
    assertEquals(
        List.of("Aa", "AaAa", "BB", "BBBB"),
        texts(MAPPER.readTree(first).at("/Statement/0/Condition/StringEquals/oss:Prefix")));
  }

  @Test
  void setOfMixedTypesIsSortedByRenderedText() throws Exception {
    Set<Object> mixed = new LinkedHashSet<>(List.of("b", 5, true, "a"));
    Set<Object> other = new LinkedHashSet<>(List.of(true, "a", "b", 5));
    assertEquals(setConditionJson(mixed), setConditionJson(other));
  }

  private static String setConditionJson(Set<?> values) {
    Statement statement =
        withCondition(Effect.DENY, ConditionOperator.STRING_EQUALS, "oss:Prefix", values);
    return AliIamPolicyTranslator.translate(doc(statement));
  }

  static Stream<Arguments> scalarRenderings() {
    return Stream.of(
        Arguments.of("s", "s"),
        Arguments.of('c', "c"),
        Arguments.of(true, "true"),
        Arguments.of(false, "false"),
        Arguments.of((byte) -1, "-1"),
        Arguments.of((short) 0, "0"),
        Arguments.of(10, "10"),
        Arguments.of(-7, "-7"),
        Arguments.of(Long.MIN_VALUE, "-9223372036854775808"),
        Arguments.of(BigInteger.TEN.pow(30), "1" + "0".repeat(30)),
        Arguments.of(BigInteger.ZERO, "0"),
        Arguments.of(new BigDecimal("1.50"), "1.50"),
        Arguments.of(new BigDecimal("1E+3"), "1000"),
        Arguments.of(new BigDecimal("-2.5E-3"), "-0.0025"),
        Arguments.of(1.5d, "1.5"),
        Arguments.of(0.1f, "0.1"),
        Arguments.of(1.0E10, "10000000000"),
        Arguments.of(1.0E-5, "0.000010"),
        Arguments.of(0.0d, "0.0"),
        Arguments.of(-0.0d, "0.0"),
        Arguments.of(-0.0f, "0.0"),
        Arguments.of(Double.MIN_VALUE, "0." + "0".repeat(323) + "49"),
        Arguments.of(Float.MAX_VALUE, "340282350000000000000000000000000000000"));
  }

  @ParameterizedTest
  @MethodSource("scalarRenderings")
  void rendersEachWhitelistedScalarAsAStringForAllowAndDeny(Object value, String expected)
      throws Exception {
    for (Effect effect : Effect.values()) {
      JsonNode node =
          conditionOf(withCondition(effect, ConditionOperator.STRING_EQUALS, "oss:Prefix", value))
              .at("/StringEquals/oss:Prefix");
      assertEquals(true, node.isTextual(), String.valueOf(value));
      assertEquals(expected, node.textValue());
    }
  }

  @Test
  void rejectsBigDecimalWhoseScaleWouldExpandUnboundedly() throws Exception {
    for (BigDecimal huge : List.of(new BigDecimal("1E+999999999"), new BigDecimal("1E-1001"))) {
      Statement statement =
          withCondition(Effect.DENY, ConditionOperator.NUMERIC_EQUALS, "kms:Days", huge);
      assertThrows(
          InvalidArgumentException.class, () -> AliIamPolicyTranslator.translate(doc(statement)));
    }
    Statement atBound =
        withCondition(
            Effect.DENY, ConditionOperator.NUMERIC_EQUALS, "kms:Days", new BigDecimal("1E+1000"));
    assertEquals(
        1001,
        conditionOf(atBound).at("/NumericEquals/kms:Days").textValue().length());
  }

  @Test
  void listOfBooleansAndNumbersBecomesListOfStringsInOrder() throws Exception {
    Statement statement =
        withCondition(
            Effect.ALLOW, ConditionOperator.STRING_EQUALS, "oss:Prefix", List.of(5, true, "a", 5));
    assertEquals(
        List.of("5", "true", "a", "5"),
        texts(conditionOf(statement).at("/StringEquals/oss:Prefix")));
  }

  @Test
  void setIsSortedAndDeduplicatedByRenderedString() throws Exception {
    Set<Object> values = new LinkedHashSet<>(List.of("1", 1, 1L, "b", true, "a"));
    assertEquals(
        List.of("1", "a", "b", "true"),
        texts(
            conditionOf(
                    withCondition(
                        Effect.DENY, ConditionOperator.STRING_EQUALS, "oss:Prefix", values))
                .at("/StringEquals/oss:Prefix")));
  }

  @Test
  void booleanAndNumericConditionsAreEmittedAsJsonStrings() {
    Statement statement =
        allow("storage:GetObject", "*")
            .condition(ConditionOperator.BOOL, "acs:SecureTransport", Boolean.TRUE)
            .condition(ConditionOperator.NUMERIC_EQUALS, "kms:RecoveryWindowInDays", 10)
            .build();
    assertEquals(
        "{\"Version\":\"1\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"oss:GetObject\"],"
            + "\"Resource\":[\"*\"],\"Condition\":{\"NumericEquals\":"
            + "{\"kms:RecoveryWindowInDays\":\"10\"},"
            + "\"Bool\":{\"acs:SecureTransport\":\"true\"}}}]}",
        AliIamPolicyTranslator.translate(doc(statement)));
  }

  private enum Probe {
    ONE
  }

  private static final class Opaque {
    @Override
    public String toString() {
      return "SECRET-MARKER";
    }
  }

  @Test
  void rejectsNonWhitelistedScalarTypesWithoutEchoingThem() {
    Object[] rejected = {
      new Date(0),
      Instant.EPOCH,
      new AtomicInteger(1),
      Probe.ONE,
      new Opaque(),
      Optional.of("x"),
      new int[] {1},
      Float.NaN,
      Double.NEGATIVE_INFINITY
    };
    for (Object value : rejected) {
      Statement statement =
          withCondition(Effect.DENY, ConditionOperator.STRING_EQUALS, "oss:Prefix", value);
      InvalidArgumentException e =
          assertThrows(
              InvalidArgumentException.class,
              () -> AliIamPolicyTranslator.translate(doc(statement)));
      assertEquals(false, String.valueOf(e.getMessage()).contains("SECRET-MARKER"));
    }
  }

  static Stream<String> unsafeSnippets() {
    return IntStream.of(
            0x200b, 0xfeff, 0x202e, 0x2066, 0xad, 0x180e, 0xd800, 0xdc00, 0xe000, 0x378)
        .mapToObj(cp -> String.valueOf((char) cp));
  }

  @ParameterizedTest
  @MethodSource("unsafeSnippets")
  void rejectsInvisibleOrAmbiguousCodePointsInBothResourceForms(String unsafe) {
    String[] resources = {
      "storage://b/k" + unsafe,
      "storage://b" + unsafe + "/k",
      "storage://b/" + unsafe + "k",
      "acs:oss:*:*:b/k" + unsafe,
      "acs:" + unsafe + "oss:*:*:b/k"
    };
    for (String resource : resources) {
      assertThrows(
          InvalidArgumentException.class,
          () ->
              AliIamPolicyTranslator.translate(
                  doc(allow("storage:GetObject", resource).build())),
          resource);
    }
  }

  private static String messageOf(Statement statement) {
    return assertThrows(
            InvalidArgumentException.class,
            () -> AliIamPolicyTranslator.translate(doc(statement)))
        .getMessage();
  }

  private static void assertSanitized(String message, String... rawFragments) {
    for (String fragment : rawFragments) {
      assertEquals(false, message.contains(fragment), message);
    }
    message.codePoints().forEach(cp -> assertEquals(false, Character.isISOControl(cp)));
    assertEquals(true, message.length() < 200, message);
  }

  @Test
  void errorMessagesNeverEchoControlOrFormatCharacters() {
    String bidi = messageOf(allow("storage:Get\u202eObject", "*").build());
    assertSanitized(bidi, "\u202e");
    String escape = messageOf(allow("storage:Get\u001bObject", "*").build());
    assertSanitized(escape, "\u001b");
    String key =
        messageOf(
            withCondition(
                Effect.DENY, ConditionOperator.STRING_EQUALS, "oss:Pre\u001bfix", "v"));
    assertSanitized(key, "\u001b");
    PolicyDocument version =
        PolicyDocument.builder()
            .version("2\nX")
            .statement(allow("storage:*", "*").build())
            .build();
    String versionMessage =
        assertThrows(
                InvalidArgumentException.class, () -> AliIamPolicyTranslator.translate(version))
            .getMessage();
    assertSanitized(versionMessage, "\n");
    String resource = messageOf(allow("storage:GetObject", "storage://b/k\u202e").build());
    assertSanitized(resource, "\u202e");
  }

  @Test
  void errorMessagesBoundTheEchoedInput() {
    String longResource = "other://" + "x".repeat(10_000);
    String message = messageOf(allow("storage:GetObject", longResource).build());
    assertSanitized(message, "x".repeat(100));
    String longKey = "oss:" + "k".repeat(10_000) + "\u0001";
    assertSanitized(
        messageOf(withCondition(Effect.DENY, ConditionOperator.BOOL, longKey, true)),
        "k".repeat(100));
  }

  @Test
  void inlineRolePolicyActionsEmitExactJsonForAllowAndDeny() {
    for (Effect effect : Effect.values()) {
      Statement statement =
          Statement.builder()
              .effect(effect)
              .action(Action.of("iam:PutRolePolicy"))
              .action(Action.of("iam:GetRolePolicy"))
              .resource("*")
              .build();
      assertEquals(
          "{\"Version\":\"1\",\"Statement\":[{\"Effect\":\""
              + (effect == Effect.ALLOW ? "Allow" : "Deny")
              + "\",\"Action\":[\"ram:CreatePolicy\",\"ram:CreatePolicyVersion\","
              + "\"ram:AttachPolicyToRole\",\"ram:GetPolicy\",\"ram:ListPoliciesForRole\"],"
              + "\"Resource\":[\"*\"]}]}",
          AliIamPolicyTranslator.translate(doc(statement)));
    }
  }

  @Test
  void inlineRolePolicyActionsAreDeduplicatedAgainstEachOtherAndSpecificRows() throws Exception {
    Statement overlapping =
        allow("iam:PutRolePolicy", "*")
            .action(Action.of("iam:AttachRolePolicy"))
            .action(Action.of("iam:PutRolePolicy"))
            .build();
    Statement withWildcard = allow("iam:*", "*").action(Action.of("iam:GetRolePolicy")).build();

    assertEquals(
        List.of("ram:CreatePolicy", "ram:CreatePolicyVersion", "ram:AttachPolicyToRole"),
        texts(translate(overlapping).at("/Statement/0/Action")));
    assertEquals(
        List.of("ram:*", "sts:AssumeRole", "ram:GetPolicy", "ram:ListPoliciesForRole"),
        texts(translate(withWildcard).at("/Statement/0/Action")));
  }

  @Test
  void inlineRolePolicyActionsKeepStatementOrderWhenMixedWithOtherActions() throws Exception {
    Statement statement =
        allow("storage:GetObject", "*")
            .action(Action.of("iam:GetRolePolicy"))
            .action(Action.of("compute:StartInstance"))
            .build();

    assertEquals(
        List.of(
            "oss:GetObject",
            "ram:GetPolicy",
            "ram:ListPoliciesForRole",
            "ecs:StartInstance",
            "ecs:StartInstances"),
        texts(translate(statement).at("/Statement/0/Action")));
  }

  /** Portable constants that are deliberately not translated; empty while every one is mapped. */
  private static final Set<Action> DELIBERATELY_REJECTED = Set.of();

  @Test
  void everyPortableActionConstantIsTranslatedOrDeliberatelyRejected() throws Exception {
    List<Action> constants = new ArrayList<>();
    for (Class<?> holder : List.of(StorageActions.class, ComputeActions.class, IamActions.class)) {
      for (Field field : holder.getFields()) {
        if (Modifier.isStatic(field.getModifiers()) && field.getType() == Action.class) {
          constants.add((Action) field.get(null));
        }
      }
    }
    assertTrue(constants.size() >= 24, "the constant holders were not scanned");

    for (Action constant : constants) {
      Statement statement =
          Statement.builder().effect(Effect.DENY).action(constant).resource("*").build();
      if (DELIBERATELY_REJECTED.contains(constant)) {
        assertThrows(
            InvalidArgumentException.class,
            () -> AliIamPolicyTranslator.translate(doc(statement)),
            constant.toString());
      } else {
        assertFalse(
            texts(translate(statement).at("/Statement/0/Action")).isEmpty(), constant.toString());
      }
    }
  }
}

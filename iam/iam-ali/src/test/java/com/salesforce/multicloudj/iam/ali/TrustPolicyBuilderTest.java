package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.iam.model.ConditionOperator;
import com.salesforce.multicloudj.iam.model.TrustConfiguration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TrustPolicyBuilderTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String TENANT = "1234567890123456";
  private static final String ROOT_ARN = "acs:ram::1234567890123456:root";

  private static Optional<TrustConfiguration> principals(String... values) {
    TrustConfiguration.Builder builder = TrustConfiguration.builder();
    for (String value : values) {
      builder.addTrustedPrincipal(value);
    }
    return Optional.of(builder.build());
  }

  private static Optional<TrustConfiguration> condition(
      String operator, String key, Object value) {
    return Optional.of(TrustConfiguration.builder().addCondition(operator, key, value).build());
  }

  private static JsonNode statement(String json) throws Exception {
    JsonNode document = MAPPER.readTree(json);
    assertEquals("1", document.get("Version").asText());
    assertEquals(1, document.get("Statement").size());
    JsonNode statement = document.get("Statement").get(0);
    assertEquals("Allow", statement.get("Effect").asText());
    assertEquals("sts:AssumeRole", statement.get("Action").asText());
    return statement;
  }

  private static List<String> texts(JsonNode array) {
    List<String> result = new ArrayList<>();
    assertTrue(array.isArray());
    array.forEach(node -> result.add(node.asText()));
    return result;
  }

  private static JsonNode principalOf(Optional<TrustConfiguration> trust) throws Exception {
    return statement(TrustPolicyBuilder.build(trust, TENANT)).get("Principal");
  }

  @Test
  void emptyConfigurationTrustsTenantRoot() throws Exception {
    JsonNode principal = principalOf(Optional.empty());

    assertEquals(List.of(ROOT_ARN), texts(principal.get("RAM")));
    assertFalse(principal.has("Service"));
  }

  @Test
  void allBlankPrincipalsFallBackToTenantRoot() throws Exception {
    TrustConfiguration trust =
        TrustConfiguration.builder().addTrustedPrincipals(List.of("", "  ")).build();

    assertEquals(List.of(ROOT_ARN), texts(principalOf(Optional.of(trust)).get("RAM")));
  }

  @ParameterizedTest
  @ValueSource(strings = {"9876543210", "1", "123", "987654321098765432109876543210"})
  void digitsOnlyOfAnyLengthBecomesAccountRoot(String id) throws Exception {
    JsonNode principal = principalOf(principals(id));

    assertEquals(List.of("acs:ram::" + id + ":root"), texts(principal.get("RAM")));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "acs:ram::1234567890:user/Alice",
        "acs:ram::1234567890:root",
        "arn:partition:iam::123456789012:role/r",
        "acs:ram::1234567890:group/g",
        "acs:ram::123:root",
        "just-a-name",
        "acs:ram::1234567890:user/a b",
        "acs:ram::1234567890:root ",
        " 1234567890",
        "123abc",
        "ram.example.com",
        "acs:ram::1234567890:root\n"
      })
  void everyOtherValueIsPassedToRamExactlyAsGiven(String value) throws Exception {
    JsonNode principal = principalOf(principals(value));

    assertEquals(List.of(value), texts(principal.get("RAM")));
    assertFalse(principal.has("Service"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"ACS:RAM::", "Acs:Ram::", "aCs:rAm::", "acs:ram::"})
  void acsRamPrefixIsLowercasedWhateverItsCase(String prefix) throws Exception {
    JsonNode principal = principalOf(principals(prefix + "1234567890:user/Alice"));

    assertEquals(List.of("acs:ram::1234567890:user/Alice"), texts(principal.get("RAM")));
  }

  @Test
  void prefixVariantsProduceIdenticalOutput() {
    String lower = TrustPolicyBuilder.build(principals("acs:ram::1234567890:root"), TENANT);

    assertEquals(lower, TrustPolicyBuilder.build(principals("ACS:RAM::1234567890:root"), TENANT));
    assertEquals(lower, TrustPolicyBuilder.build(principals("Acs:Ram::1234567890:root"), TENANT));
  }

  @Test
  void onlyThePrefixIsNormalizedTheRemainderKeepsItsCase() throws Exception {
    JsonNode principal =
        principalOf(
            principals(
                "ACS:RAM::1234567890:ROOT",
                "ACS:RAM::1234567890:USER/Alice",
                "acs:ram::1234567890:role/MiXed"));

    assertEquals(
        List.of(
            "acs:ram::1234567890:ROOT",
            "acs:ram::1234567890:USER/Alice",
            "acs:ram::1234567890:role/MiXed"),
        texts(principal.get("RAM")));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "ACS:RAM:1234567890:root",
        "ACS:RAM:",
        "x-ACS:RAM::1234567890:root",
        "prefix:acs:ram::1234567890:root",
        "acs:ramx::1234567890:root"
      })
  void valuesThatDoNotStartWithTheFullPrefixAreNotAltered(String value) throws Exception {
    assertEquals(List.of(value), texts(principalOf(principals(value)).get("RAM")));
  }

  @Test
  void duplicatesDifferingOnlyByPrefixCaseCollapse() throws Exception {
    JsonNode principal =
        principalOf(
            principals("ACS:RAM::1234567890:root", "acs:ram::1234567890:root", "1234567890"));

    assertEquals(List.of("acs:ram::1234567890:root"), texts(principal.get("RAM")));
  }

  @ParameterizedTest
  @ValueSource(strings = {"ACS:RAM::*:root", "Acs:Ram::1234567890:user/*", "ACS:RAM::*"})
  void wildcardIsStillRejectedBehindAnUppercasePrefix(String principal) {
    assertThrows(
        InvalidArgumentException.class,
        () -> TrustPolicyBuilder.build(principals(principal), TENANT));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "acs:ram::123:role/foo.aliyuncs.com",
        "ACS:RAM::123:role/foo.aliyuncs.com",
        "Acs:Ram::123:user/Foo.Aliyuncs.Com"
      })
  void arnEndingWithTheServiceSuffixStillGoesToRam(String arn) throws Exception {
    JsonNode principal = principalOf(principals(arn));

    assertEquals(
        List.of("acs:ram::" + arn.substring("acs:ram::".length())), texts(principal.get("RAM")));
    assertFalse(principal.has("Service"));
  }

  @Test
  void arnWithServiceSuffixKeepsRemainderCaseAndRealServiceStillRoutesToService()
      throws Exception {
    JsonNode principal =
        principalOf(principals("acs:ram::123:role/Foo.Aliyuncs.Com", "ECS.ALIYUNCS.COM"));

    assertEquals(List.of("acs:ram::123:role/Foo.Aliyuncs.Com"), texts(principal.get("RAM")));
    assertEquals(List.of("ecs.aliyuncs.com"), texts(principal.get("Service")));
  }

  @Test
  void sameDocumentIsUnaffectedByArnsWithTheServiceSuffix() {
    String doc =
        "{\"Statement\":[{\"Principal\":{\"RAM\":[\"acs:ram::123:role/Foo.Aliyuncs.Com\"]}}]}";
    String upperPrefix = doc.replace("acs:ram", "ACS:RAM");

    assertTrue(TrustPolicyBuilder.sameDocument(doc, upperPrefix));
    assertFalse(
        TrustPolicyBuilder.sameDocument(doc, doc.replace("Foo.Aliyuncs.Com", "foo.aliyuncs.com")));
  }

  @ParameterizedTest
  @ValueSource(strings = {" stringEquals", "stringEquals ", "\tSTRINGEQUALS\n", "  StringEquals  "})
  void operatorNamesAreStrippedBeforeMatching(String operator) throws Exception {
    JsonNode condition =
        statement(TrustPolicyBuilder.build(condition(operator, "sts:k", "v"), TENANT))
            .get("Condition");

    assertEquals("v", condition.get("StringEquals").get("sts:k").asText());
    assertEquals(1, condition.size());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"  ForAllValues:StringEquals", "ForAnyValue:StringLike  ", " forallvalues:x "})
  void paddedSetOperatorsAreStillRejected(String operator) {
    assertThrows(
        InvalidArgumentException.class,
        () -> TrustPolicyBuilder.build(condition(operator, "sts:k", "v"), TENANT));
  }

  @Test
  void unknownOperatorsAreEmittedStrippedForRamToJudge() throws Exception {
    String json =
        TrustPolicyBuilder.build(condition("  StringEqualsIgnoreCase ", "sts:k", "v"), TENANT);
    JsonNode condition = statement(json).get("Condition");

    assertEquals("v", condition.get("StringEqualsIgnoreCase").get("sts:k").asText());
  }

  @Test
  void whitespaceOnlyOperatorIsHandledLikeTheEmptyOperator() throws Exception {
    String blank = TrustPolicyBuilder.build(condition("   ", "sts:k", "v"), TENANT);

    assertEquals(blank, TrustPolicyBuilder.build(condition("", "sts:k", "v"), TENANT));
    assertEquals("v", statement(blank).get("Condition").get("").get("sts:k").asText());
  }

  @ParameterizedTest
  @ValueSource(strings = {"ecs.aliyuncs.com", "ECS.ALIYUNCS.COM", "Ecs.AliyunCS.com"})
  void serviceSuffixGoesToServiceLowercased(String value) throws Exception {
    JsonNode principal = principalOf(principals(value));

    assertEquals(List.of("ecs.aliyuncs.com"), texts(principal.get("Service")));
    assertFalse(principal.has("RAM"));
  }

  @Test
  void unknownServiceNamesWithTheSuffixStillGoToServiceForRamToJudge() throws Exception {
    JsonNode principal = principalOf(principals("whatever.aliyuncs.com"));

    assertEquals(List.of("whatever.aliyuncs.com"), texts(principal.get("Service")));
  }

  @Test
  void mixedFormsAreRoutedAndBlanksSkipped() throws Exception {
    JsonNode principal =
        principalOf(
            principals("1234567890", "", "ecs.aliyuncs.com", "acs:ram::1234567890:user/u"));

    assertEquals(
        List.of("acs:ram::1234567890:root", "acs:ram::1234567890:user/u"),
        texts(principal.get("RAM")));
    assertEquals(List.of("ecs.aliyuncs.com"), texts(principal.get("Service")));
  }

  @Test
  void principalsAreAlwaysArraysSortedAndDeduplicated() throws Exception {
    JsonNode principal =
        principalOf(
            principals(
                "2222222222",
                "1111111111",
                "1111111111",
                "b.aliyuncs.com",
                "a.aliyuncs.com",
                "B.aliyuncs.com"));

    assertEquals(
        List.of("acs:ram::1111111111:root", "acs:ram::2222222222:root"),
        texts(principal.get("RAM")));
    assertEquals(List.of("a.aliyuncs.com", "b.aliyuncs.com"), texts(principal.get("Service")));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "*",
        "acs:ram::*:root",
        "acs:ram::1234567890:user/*",
        "acs:ram::1234567890:role/a*b",
        "acs:ram::1234567890:*",
        "*.aliyuncs.com",
        "ecs.*.aliyuncs.com",
        " * ",
        "123*"
      })
  void wildcardPrincipalsAreRejectedInAnyPosition(String principal) {
    assertThrows(
        InvalidArgumentException.class,
        () -> TrustPolicyBuilder.build(principals(principal), TENANT));
  }

  @Test
  void wildcardAmongValidPrincipalsRejectsEverything() {
    assertThrows(
        InvalidArgumentException.class,
        () -> TrustPolicyBuilder.build(principals("1234567890", "*"), TENANT));
  }

  @Test
  void blankOrNullTenantIsRejectedOnlyWhenTheFallbackNeedsIt() {
    for (String tenant : new String[] {null, "", "   "}) {
      assertThrows(
          InvalidArgumentException.class, () -> TrustPolicyBuilder.build(Optional.empty(), tenant));
      assertTrue(TrustPolicyBuilder.build(principals("1234567890"), tenant).contains("1234567890"));
    }
  }

  @Test
  void tenantIsNotValidatedLocallyBeyondBeingPresent() throws Exception {
    JsonNode principal =
        statement(TrustPolicyBuilder.build(Optional.empty(), "123")).get("Principal");

    assertEquals(List.of("acs:ram::123:root"), texts(principal.get("RAM")));
  }

  @Test
  void portableOperatorNamesAreEmittedInRamForm() throws Exception {
    String expected = TrustPolicyBuilder.build(condition("StringEquals", "sts:k", "x"), TENANT);

    for (String spelling : new String[] {"stringEquals", "STRINGEQUALS"}) {
      assertEquals(
          expected, TrustPolicyBuilder.build(condition(spelling, "sts:k", "x"), TENANT));
    }
    assertEquals(
        "x", statement(expected).get("Condition").get("StringEquals").get("sts:k").asText());
    assertTrue(
        TrustPolicyBuilder.build(condition("IPADDRESS", "acs:SourceIp", "10.0.0.1"), TENANT)
            .contains("\"IpAddress\""));
  }

  @Test
  void everyPortableOperatorIsCapitalized() {
    for (ConditionOperator operator : ConditionOperator.values()) {
      String name = operator.getValue();
      String json = TrustPolicyBuilder.build(condition(name, "sts:k", "v"), TENANT);
      String ramName = Character.toUpperCase(name.charAt(0)) + name.substring(1);
      assertTrue(json.contains("\"" + ramName + "\""));
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"StringEqualsIgnoreCase", "StringNotEqualsIgnoreCase", "stringEqualz", "Null", ""})
  void otherOperatorNamesPassThroughUnchanged(String operator) throws Exception {
    JsonNode condition =
        statement(TrustPolicyBuilder.build(condition(operator, "sts:k", "v"), TENANT))
            .get("Condition");

    assertEquals("v", condition.get(operator).get("sts:k").asText());
  }

  @Test
  void anyValueShapePassesThroughToTheDocument() throws Exception {
    Map<String, Object> keys = new HashMap<>();
    keys.put("sts:string", "s");
    keys.put("sts:number", 5);
    keys.put("sts:bool", true);
    keys.put("sts:list", List.of("x", "y"));
    keys.put("sts:emptyString", "");
    keys.put("sts:emptyList", List.of());
    keys.put("sts:nested", Map.of("a", "b"));
    JsonNode condition =
        statement(
                TrustPolicyBuilder.build(
                    Optional.of(buildWith("StringEquals", keys)), TENANT))
            .get("Condition")
            .get("StringEquals");

    assertEquals("s", condition.get("sts:string").asText());
    assertEquals(5, condition.get("sts:number").asInt());
    assertTrue(condition.get("sts:bool").asBoolean());
    assertEquals(List.of("x", "y"), texts(condition.get("sts:list")));
    assertEquals("", condition.get("sts:emptyString").asText());
    assertEquals(0, condition.get("sts:emptyList").size());
    assertEquals("b", condition.get("sts:nested").get("a").asText());
  }

  private static TrustConfiguration buildWith(String operator, Map<String, Object> keys) {
    TrustConfiguration.Builder builder = TrustConfiguration.builder();
    keys.forEach((key, value) -> builder.addCondition(operator, key, value));
    return builder.build();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "ForAllValues:StringEquals",
        "ForAnyValue:StringEquals",
        "forallvalues:StringEquals",
        "FORANYVALUE:StringLike",
        "ForAllValues:",
        "  ForAnyValue:StringEquals"
      })
  void setOperatorsAreRejected(String operator) {
    assertThrows(
        InvalidArgumentException.class,
        () -> TrustPolicyBuilder.build(condition(operator, "sts:k", "v"), TENANT));
  }

  @Test
  void operatorMerelyContainingAForAllValuesWordIsNotRejected() {
    assertTrue(
        TrustPolicyBuilder.build(condition("XForAllValues:Y", "sts:k", "v"), TENANT)
            .contains("XForAllValues:Y"));
  }

  @Test
  void emptyOrNullKeyMapsAreRejected() {
    Map<String, Map<String, Object>> empty = new HashMap<>();
    empty.put("StringEquals", Map.of());
    Map<String, Map<String, Object>> nullKeys = new HashMap<>();
    nullKeys.put("StringEquals", null);

    for (Map<String, Map<String, Object>> conditions : List.of(empty, nullKeys)) {
      TrustConfiguration trust = withConditions(conditions);
      assertThrows(
          InvalidArgumentException.class,
          () -> TrustPolicyBuilder.build(Optional.of(trust), TENANT));
    }
  }

  @Test
  void emptyKeyMapAlongsideAValidOperatorIsStillRejected() {
    Map<String, Map<String, Object>> conditions = new HashMap<>();
    conditions.put("StringEquals", Map.of("sts:k", "v"));
    conditions.put("Bool", Map.of());

    assertThrows(
        InvalidArgumentException.class,
        () -> TrustPolicyBuilder.build(Optional.of(withConditions(conditions)), TENANT));
  }

  @Test
  void nullOperatorIsRejected() {
    Map<String, Map<String, Object>> conditions = new HashMap<>();
    conditions.put(null, Map.of("sts:k", "v"));

    assertThrows(
        InvalidArgumentException.class,
        () -> TrustPolicyBuilder.build(Optional.of(withConditions(conditions)), TENANT));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "\t"})
  void blankConditionKeyIsRejected(String key) {
    Map<String, Object> keys = new HashMap<>();
    keys.put(key, "v");
    assertThrows(
        InvalidArgumentException.class,
        () ->
            TrustPolicyBuilder.build(
                Optional.of(withConditions(Map.of("StringEquals", keys))), TENANT));
  }

  @Test
  void sameKeyThroughTwoSpellingsOfOneOperatorIsRejected() {
    TrustConfiguration trust =
        TrustConfiguration.builder()
            .addCondition("stringEquals", "sts:k", "a")
            .addCondition("StringEquals", "sts:k", "b")
            .build();

    assertThrows(
        InvalidArgumentException.class,
        () -> TrustPolicyBuilder.build(Optional.of(trust), TENANT));
  }

  @Test
  void differentKeysThroughTwoSpellingsAreMerged() throws Exception {
    TrustConfiguration trust =
        TrustConfiguration.builder()
            .addCondition("stringEquals", "sts:a", "1")
            .addCondition("StringEquals", "sts:b", "2")
            .build();
    JsonNode condition =
        statement(TrustPolicyBuilder.build(Optional.of(trust), TENANT))
            .get("Condition")
            .get("StringEquals");

    assertEquals("1", condition.get("sts:a").asText());
    assertEquals("2", condition.get("sts:b").asText());
  }

  @Test
  void conditionBlockIsOmittedWhenThereAreNoConditions() throws Exception {
    String json = TrustPolicyBuilder.build(principals("1234567890"), TENANT);
    assertFalse(statement(json).has("Condition"));
  }

  @Test
  void outputIsDeterministicAndSorted() {
    TrustConfiguration first =
        TrustConfiguration.builder()
            .addCondition("StringEquals", "sts:b", "1")
            .addCondition("Bool", "sts:z", true)
            .addCondition("StringEquals", "sts:a", "2")
            .build();
    TrustConfiguration second =
        TrustConfiguration.builder()
            .addCondition("StringEquals", "sts:a", "2")
            .addCondition("StringEquals", "sts:b", "1")
            .addCondition("Bool", "sts:z", true)
            .build();

    String json = TrustPolicyBuilder.build(Optional.of(first), TENANT);

    assertEquals(json, TrustPolicyBuilder.build(Optional.of(first), TENANT));
    assertEquals(json, TrustPolicyBuilder.build(Optional.of(second), TENANT));
    assertTrue(json.indexOf("\"Bool\"") < json.indexOf("\"StringEquals\""));
    assertTrue(json.indexOf("sts:a") < json.indexOf("sts:b"));
  }

  @Test
  void nullOptionalIsRejected() {
    assertThrows(InvalidArgumentException.class, () -> TrustPolicyBuilder.build(null, TENANT));
  }

  /** The condition map is mutable, which is the only way to reach states the builder rejects. */
  private static TrustConfiguration withConditions(
      Map<String, Map<String, Object>> conditions) {
    TrustConfiguration trust = TrustConfiguration.builder().build();
    trust.getConditions().putAll(conditions);
    return trust;
  }

  private static final String DOC =
      "{\"Version\":\"1\",\"Statement\":[{\"Effect\":\"Allow\","
          + "\"Action\":\"sts:AssumeRole\",\"Principal\":{\"RAM\":[\"acs:ram::1234567890:root\"],"
          + "\"Service\":[\"ecs.aliyuncs.com\"]}}]}";

  @Test
  void sameDocumentTreatsScalarAndArrayPrincipalsAsEqual() {
    String scalar =
        DOC.replace("[\"acs:ram::1234567890:root\"]", "\"acs:ram::1234567890:root\"")
            .replace("[\"ecs.aliyuncs.com\"]", "\"ecs.aliyuncs.com\"");

    assertTrue(TrustPolicyBuilder.sameDocument(DOC, scalar));
    assertTrue(TrustPolicyBuilder.sameDocument(scalar, DOC));
  }

  @Test
  void sameDocumentIgnoresServiceCaseButNotArnCase() {
    String upperService = DOC.replace("ecs.aliyuncs.com", "ECS.aliyuncs.com");
    String upperArn = DOC.replace("acs:ram::1234567890:root", "ACS:RAM::1234567890:ROOT");

    assertTrue(TrustPolicyBuilder.sameDocument(DOC, upperService));
    assertFalse(TrustPolicyBuilder.sameDocument(DOC, upperArn));
  }

  @Test
  void sameDocumentIgnoresKeyOrderAndFormatting() {
    String reordered =
        "{\"Statement\":[{\"Principal\":{\"Service\":[\"ecs.aliyuncs.com\"],"
            + "\"RAM\":[\"acs:ram::1234567890:root\"]},\"Action\":\"sts:AssumeRole\","
            + "\"Effect\":\"Allow\"}],\"Version\":\"1\"}";

    assertTrue(TrustPolicyBuilder.sameDocument(DOC, reordered));
    assertTrue(TrustPolicyBuilder.sameDocument(DOC, "  " + DOC.replace(",", ",\n  ")));
  }

  @Test
  void sameDocumentIsFalseForDifferentContent() {
    assertFalse(TrustPolicyBuilder.sameDocument(DOC, DOC.replace("1234567890", "1234567891")));
    assertFalse(TrustPolicyBuilder.sameDocument(DOC, DOC.replace("Allow", "Deny")));
    String extraService =
        DOC.replace("\"ecs.aliyuncs.com\"", "\"ecs.aliyuncs.com\",\"x.aliyuncs.com\"");
    assertFalse(TrustPolicyBuilder.sameDocument(DOC, extraService));
    assertFalse(TrustPolicyBuilder.sameDocument(DOC, DOC.replace("\"Service\"", "\"Federated\"")));
  }

  @Test
  void sameDocumentNormalizesTheAcsRamPrefixOfBothSides() {
    String upperPrefix = DOC.replace("acs:ram::1234567890:root", "ACS:RAM::1234567890:root");

    assertTrue(TrustPolicyBuilder.sameDocument(upperPrefix, DOC));
    assertTrue(TrustPolicyBuilder.sameDocument(DOC, upperPrefix));
    assertTrue(
        TrustPolicyBuilder.sameDocument(
            upperPrefix, DOC.replace("acs:ram::1234567890:root", "Acs:Ram::1234567890:root")));
  }

  @Test
  void sameDocumentStillComparesThePrincipalRemainderExactly() {
    String upperRoot = DOC.replace("acs:ram::1234567890:root", "acs:ram::1234567890:ROOT");
    String upperPrefixAndRoot = DOC.replace("acs:ram::1234567890:root", "ACS:RAM::1234567890:ROOT");
    String otherAccount = DOC.replace("acs:ram::1234567890:root", "ACS:RAM::1234567891:root");
    String otherType = DOC.replace("acs:ram::1234567890:root", "ACS:RAM::1234567890:user/u");

    assertFalse(TrustPolicyBuilder.sameDocument(DOC, upperRoot));
    assertFalse(TrustPolicyBuilder.sameDocument(DOC, upperPrefixAndRoot));
    assertFalse(TrustPolicyBuilder.sameDocument(DOC, otherAccount));
    assertFalse(TrustPolicyBuilder.sameDocument(DOC, otherType));
  }

  @Test
  void sameDocumentNormalizesPrefixInScalarPrincipals() {
    String scalarUpper =
        DOC.replace("[\"acs:ram::1234567890:root\"]", "\"ACS:RAM::1234567890:root\"");

    assertTrue(TrustPolicyBuilder.sameDocument(DOC, scalarUpper));
  }

  @Test
  void sameDocumentOfOurOutputAgainstRamNormalizedFormIsTrue() {
    String built = TrustPolicyBuilder.build(principals("ECS.ALIYUNCS.COM", "1234567890"), TENANT);
    String stored =
        "{\n  \"Statement\": [\n    {\n      \"Action\": \"sts:AssumeRole\",\n"
            + "      \"Effect\": \"Allow\",\n      \"Principal\": {\n"
            + "        \"RAM\": \"acs:ram::1234567890:root\",\n"
            + "        \"Service\": \"ecs.aliyuncs.com\"\n      }\n    }\n  ],\n"
            + "  \"Version\": \"1\"\n}";

    assertTrue(TrustPolicyBuilder.sameDocument(built, stored));
  }

  @Test
  void sameDocumentIsFalseForUnparseableOrNullInput() {
    assertFalse(TrustPolicyBuilder.sameDocument("not json", "{}"));
    assertFalse(TrustPolicyBuilder.sameDocument("{}", "{"));
    assertFalse(TrustPolicyBuilder.sameDocument(null, "{}"));
    assertFalse(TrustPolicyBuilder.sameDocument("{}", null));
    assertTrue(TrustPolicyBuilder.sameDocument("{}", "  {}  "));
  }

  @Test
  void sameDocumentToleratesDocumentsWithoutStatementsOrPrincipals() {
    assertFalse(TrustPolicyBuilder.sameDocument("{\"Statement\":\"x\"}", DOC));
    assertTrue(TrustPolicyBuilder.sameDocument("{\"Statement\":[{}]}", "{\"Statement\":[{}]}"));
  }
}

package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.aliyun.ram20150501.models.GetPolicyResponseBody;
import com.aliyun.ram20150501.models.GetPolicyResponseBody.GetPolicyResponseBodyDefaultPolicyVersion;
import com.aliyun.ram20150501.models.GetPolicyResponseBody.GetPolicyResponseBodyPolicy;
import com.aliyun.ram20150501.models.ListPoliciesResponseBody.ListPoliciesResponseBodyPoliciesPolicy;
import com.aliyun.ram20150501.models.ListPoliciesResponseBody.ListPoliciesResponseBodyPoliciesPolicyTags;
import com.aliyun.ram20150501.models.ListPoliciesResponseBody.ListPoliciesResponseBodyPoliciesPolicyTagsTag;
import com.aliyun.ram20150501.models.ListTagResourcesResponseBody.ListTagResourcesResponseBodyTagResources;
import com.aliyun.tea.TeaException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.iam.ali.InlinePolicyNaming.PolicyTag;
import com.salesforce.multicloudj.iam.ali.OwnershipReader.OwnedPolicy;
import com.salesforce.multicloudj.iam.ali.OwnershipReader.Resolved;
import com.salesforce.multicloudj.iam.ali.OwnershipReader.State;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OwnershipReaderTest {

  private static final String ROLE = "app-role";
  private static final String POLICY = "MyPolicy";
  private static final String DOC = "{\"Version\":\"1\"}";

  private RamGateway gateway;
  private OwnershipReader reader;
  private String nativeName;

  @BeforeEach
  void setUp() {
    gateway = mock(RamGateway.class);
    reader = new OwnershipReader(gateway);
    nativeName = InlinePolicyNaming.nativeName(ROLE, POLICY);
  }

  private static TeaException tea(String code, int status) {
    TeaException exception = new TeaException();
    exception.setCode(code);
    exception.setStatusCode(status);
    return exception;
  }

  private static List<PolicyTag> markers(String role, String policy) {
    return new ArrayList<>(InlinePolicyNaming.tagsFor(role, policy));
  }

  private static GetPolicyResponseBody policyBody(String type, String name, String document) {
    return new GetPolicyResponseBody()
        .setPolicy(new GetPolicyResponseBodyPolicy().setPolicyType(type).setPolicyName(name))
        .setDefaultPolicyVersion(
            new GetPolicyResponseBodyDefaultPolicyVersion().setPolicyDocument(document));
  }

  private static List<ListTagResourcesResponseBodyTagResources> tagRows(
      String resource, List<PolicyTag> tags) {
    List<ListTagResourcesResponseBodyTagResources> rows = new ArrayList<>();
    for (PolicyTag tag : tags) {
      rows.add(
          new ListTagResourcesResponseBodyTagResources()
              .setResourceName(resource)
              .setTagKey(tag.key())
              .setTagValue(tag.value()));
    }
    return rows;
  }

  private void givenPolicy(String type, String name, List<PolicyTag> tags) {
    when(gateway.getPolicy(any())).thenReturn(policyBody(type, name, DOC));
    when(gateway.listTagResources(any())).thenReturn(tagRows(name, tags));
  }

  private void verifyNoMutation() {
    verify(gateway, never()).createPolicy(any(), any(), any(), any());
    verify(gateway, never()).createPolicyVersion(any(), any());
    verify(gateway, never()).deletePolicyVersion(any(), any());
    verify(gateway, never()).deletePolicy(any());
    verify(gateway, never()).attachPolicyToRole(any(), any());
    verify(gateway, never()).detachPolicyFromRole(any(), any());
  }

  @Test
  void ownedPolicyReturnsItsStoredDocumentAndReadsWithTheDerivedName() {
    givenPolicy("Custom", nativeName, markers(ROLE, POLICY));

    Resolved resolved = reader.resolve(ROLE, POLICY);

    assertEquals(State.OWNED, resolved.state());
    assertEquals(DOC, resolved.document());
    verify(gateway).getPolicy(nativeName);
    verify(gateway).listTagResources(List.of(nativeName));
    verifyNoMutation();
  }

  @Test
  void aMissingPolicyIsMissingWithoutReadingTags() {
    when(gateway.getPolicy(any())).thenThrow(tea("EntityNotExist.Policy", 404));

    assertEquals(State.MISSING, reader.resolve(ROLE, POLICY).state());

    verify(gateway, never()).listTagResources(any());
    verifyNoMutation();
  }

  @Test
  void anyOtherFailureOfTheLookupPropagates() {
    TeaException denied = tea("NoPermission", 403);
    when(gateway.getPolicy(any())).thenThrow(denied);
    TeaException missingRole = tea("EntityNotExist.Role", 404);
    when(gateway.listTagResources(any())).thenThrow(missingRole);

    assertSame(denied, assertThrows(TeaException.class, () -> reader.resolve(ROLE, POLICY)));
    verifyNoMutation();
  }

  @Test
  void aDeniedTagReadFailsClosedWithoutMutationAndWithoutTheDocument() {
    when(gateway.getPolicy(any())).thenReturn(policyBody("Custom", nativeName, DOC));
    TeaException denied = tea("NoPermission", 403);
    when(gateway.listTagResources(any())).thenThrow(denied);

    TeaException thrown = assertThrows(TeaException.class, () -> reader.resolve(ROLE, POLICY));

    assertSame(denied, thrown);
    assertFalse(String.valueOf(thrown.getMessage()).contains(DOC));
    verifyNoMutation();
  }

  @Test
  void aTruncatedTagReadPropagatesInsteadOfProvingOwnership() {
    when(gateway.getPolicy(any())).thenReturn(policyBody("Custom", nativeName, DOC));
    UnknownException truncated = new UnknownException("RAM tag list exceeded 100 pages");
    when(gateway.listTagResources(any())).thenThrow(truncated);

    assertSame(truncated, assertThrows(UnknownException.class, () -> reader.resolve(ROLE, POLICY)));
    verifyNoMutation();
  }

  @Test
  void aSystemPolicyIsNotOwnedEvenWithTheRightTags() {
    givenPolicy("System", nativeName, markers(ROLE, POLICY));

    assertEquals(State.NOT_OWNED, reader.resolve(ROLE, POLICY).state());
    verifyNoMutation();
  }

  @Test
  void aStoredNameThatDiffersBeyondCaseIsNotOwned() {
    givenPolicy("Custom", nativeName + "x", markers(ROLE, POLICY));

    assertEquals(State.NOT_OWNED, reader.resolve(ROLE, POLICY).state());
  }

  @Test
  void aNameOnlyMatchWithoutTagsIsNotOwned() {
    givenPolicy("Custom", nativeName, List.of());

    assertEquals(State.NOT_OWNED, reader.resolve(ROLE, POLICY).state());
    verifyNoMutation();
  }

  @Test
  void aDescriptionOnlyMatchIsNotOwned() {
    GetPolicyResponseBody body = policyBody("Custom", nativeName, DOC);
    body.getPolicy().setDescription(InlinePolicyNaming.description(ROLE, POLICY));
    when(gateway.getPolicy(any())).thenReturn(body);
    when(gateway.listTagResources(any())).thenReturn(List.of());

    assertEquals(State.NOT_OWNED, reader.resolve(ROLE, POLICY).state());
  }

  @Test
  void aCaseCollidingNameIsNotOwnedUnlessThePolicyTagIsExactlyEqual() {
    String stored = InlinePolicyNaming.nativeName(ROLE, POLICY.toLowerCase());
    givenPolicy("Custom", stored, markers(ROLE, POLICY.toLowerCase()));

    assertEquals(State.NOT_OWNED, reader.resolve(ROLE, POLICY).state());

    givenPolicy("Custom", stored, markers(ROLE, POLICY));

    assertEquals(State.OWNED, reader.resolve(ROLE, POLICY).state());
  }

  @Test
  void tagRowsOfOtherResourcesAreIgnored() {
    when(gateway.getPolicy(any())).thenReturn(policyBody("Custom", nativeName, DOC));
    List<ListTagResourcesResponseBodyTagResources> rows =
        tagRows("other-policy", markers(ROLE, POLICY));
    when(gateway.listTagResources(any())).thenReturn(rows);

    assertEquals(State.NOT_OWNED, reader.resolve(ROLE, POLICY).state());
  }

  @Test
  void extraTagsDoNotPreventOwnership() {
    List<PolicyTag> tags = markers(ROLE, POLICY);
    tags.add(new PolicyTag("team", "x"));
    givenPolicy("Custom", nativeName, tags);

    assertEquals(State.OWNED, reader.resolve(ROLE, POLICY).state());
  }

  @Test
  void eachWrongMarkerValueOrMissingMarkerMeansNotOwned() {
    List<List<PolicyTag>> cases =
        List.of(
            List.of(
                new PolicyTag("multicloudj-managed", "Inline-Policy"),
                new PolicyTag("multicloudj-role", ROLE),
                new PolicyTag("multicloudj-policy", POLICY)),
            List.of(
                new PolicyTag("multicloudj-managed", "inline-policy"),
                new PolicyTag("multicloudj-role", "App-Role"),
                new PolicyTag("multicloudj-policy", POLICY)),
            List.of(
                new PolicyTag("multicloudj-role", ROLE),
                new PolicyTag("multicloudj-policy", POLICY)),
            List.of(
                new PolicyTag("multicloudj-managed", "inline-policy"),
                new PolicyTag("multicloudj-policy", POLICY)),
            List.of(
                new PolicyTag("multicloudj-managed", "inline-policy"),
                new PolicyTag("multicloudj-role", ROLE)),
            List.of(
                new PolicyTag("multicloudj-managed", null),
                new PolicyTag("multicloudj-role", ROLE),
                new PolicyTag("multicloudj-policy", POLICY)));
    for (List<PolicyTag> tags : cases) {
      assertFalse(reader.isOwned(tags, ROLE, POLICY), tags.toString());
      assertTrue(reader.ownedPolicyName(nativeName, tags, ROLE).isEmpty(), tags.toString());
    }
  }

  @Test
  void aPolicyTagThatDiffersOnlyInCaseIsNotOwnedForThatNameButNamesItsOwnPolicy() {
    List<PolicyTag> tags = markers(ROLE, "mypolicy");

    assertFalse(reader.isOwned(tags, ROLE, POLICY));
    assertEquals(Optional.of("mypolicy"), reader.ownedPolicyName(nativeName, tags, ROLE));
  }

  @Test
  void aCaseVariantOfAMarkerKeyMeansNotOwned() {
    List<PolicyTag> tags = markers(ROLE, POLICY);
    tags.set(1, new PolicyTag("MultiCloudJ-Role", ROLE));

    assertFalse(reader.isOwned(tags, ROLE, POLICY));
    assertTrue(reader.ownedPolicyName(nativeName, tags, ROLE).isEmpty());

    List<PolicyTag> withExtraVariant = markers(ROLE, POLICY);
    withExtraVariant.add(new PolicyTag("MULTICLOUDJ-MANAGED", "inline-policy"));

    assertFalse(reader.isOwned(withExtraVariant, ROLE, POLICY));
  }

  @Test
  void aDuplicateMarkerKeyIsAmbiguousEvenWithIdenticalValues() {
    List<PolicyTag> same = markers(ROLE, POLICY);
    same.add(new PolicyTag("multicloudj-policy", POLICY));
    List<PolicyTag> different = markers(ROLE, POLICY);
    different.add(new PolicyTag("multicloudj-policy", "Other"));

    assertFalse(reader.isOwned(same, ROLE, POLICY));
    assertFalse(reader.isOwned(different, ROLE, POLICY));
    assertTrue(reader.ownedPolicyName(nativeName, same, ROLE).isEmpty());
  }

  @Test
  void anEmptyOrNullTagReadIsNotOwned() {
    assertFalse(reader.isOwned(List.of(), ROLE, POLICY));
    assertFalse(reader.isOwned(null, ROLE, POLICY));
    assertTrue(reader.ownedPolicyName(nativeName, List.of(), ROLE).isEmpty());
  }

  @Test
  void anOwnedPolicyWithoutADocumentFailsClosed() {
    when(gateway.getPolicy(any())).thenReturn(policyBody("Custom", nativeName, null));
    when(gateway.listTagResources(any())).thenReturn(tagRows(nativeName, markers(ROLE, POLICY)));

    assertThrows(UnknownException.class, () -> reader.resolve(ROLE, POLICY));
  }

  @Test
  void ownedPolicyNameReadsTheCallerNameFromTheTagsAndChecksTheDerivedName() {
    List<PolicyTag> tags = markers(ROLE, POLICY);

    assertEquals(Optional.of(POLICY), reader.ownedPolicyName(nativeName, tags, ROLE));
    assertEquals(
        Optional.of(POLICY),
        reader.ownedPolicyName(nativeName.toLowerCase(), tags, ROLE));
    assertTrue(reader.ownedPolicyName(nativeName + "x", tags, ROLE).isEmpty());
    assertTrue(reader.ownedPolicyName(nativeName, tags, "other-role").isEmpty());
  }

  @Test
  void ownedPolicyNameRejectsAnUnsupportedPolicyNameInTheTag() {
    String bad = "bad+name";
    List<PolicyTag> tags = markers(ROLE, bad);

    assertTrue(
        reader
            .ownedPolicyName(InlinePolicyNaming.nativeName(ROLE, bad), tags, ROLE)
            .isEmpty());
  }

  private static ListPoliciesResponseBodyPoliciesPolicy row(
      String type, String name, List<PolicyTag> tags) {
    ListPoliciesResponseBodyPoliciesPolicy row =
        new ListPoliciesResponseBodyPoliciesPolicy().setPolicyType(type).setPolicyName(name);
    if (tags != null) {
      List<ListPoliciesResponseBodyPoliciesPolicyTagsTag> nativeTags = new ArrayList<>();
      for (PolicyTag tag : tags) {
        nativeTags.add(
            new ListPoliciesResponseBodyPoliciesPolicyTagsTag()
                .setTagKey(tag.key())
                .setTagValue(tag.value()));
      }
      row.setTags(new ListPoliciesResponseBodyPoliciesPolicyTags().setTag(nativeTags));
    }
    return row;
  }

  @Test
  void enumerationKeepsOnlyExactlyOwnedRowsAndAsksWithThePrefilter() {
    String second = InlinePolicyNaming.nativeName(ROLE, "Second");
    String otherRolePolicy = InlinePolicyNaming.nativeName("other-role", POLICY);
    when(gateway.listPolicies(any()))
        .thenReturn(
            List.of(
                row("Custom", nativeName, markers(ROLE, POLICY)),
                row("Custom", second, markers(ROLE, "Second")),
                row("Custom", InlinePolicyNaming.nativeName(ROLE, "NoTags"), null),
                row("Custom", otherRolePolicy, markers("other-role", POLICY)),
                row("Custom", InlinePolicyNaming.nativeName(ROLE, "Mismatch"), markers(ROLE, "X")),
                row("Custom", "mcj-000000000000-" + POLICY, markers(ROLE, POLICY)),
                row("Custom", InlinePolicyNaming.nativeName(ROLE, "Tagged"), tagsWithVariantKey()),
                row("System", InlinePolicyNaming.nativeName(ROLE, "Sys"), markers(ROLE, "Sys")),
                row("Custom", null, markers(ROLE, POLICY))));

    List<OwnedPolicy> owned = reader.enumerateOwned(ROLE);

    assertEquals(
        List.of(new OwnedPolicy(nativeName, POLICY), new OwnedPolicy(second, "Second")), owned);
    verify(gateway)
        .listPolicies(
            List.of(
                new PolicyTag("multicloudj-managed", "inline-policy"),
                new PolicyTag("multicloudj-role", ROLE)));
    verifyNoMutation();
  }

  private static List<PolicyTag> tagsWithVariantKey() {
    List<PolicyTag> tags = markers(ROLE, "Tagged");
    tags.add(new PolicyTag("Multicloudj-Policy", "Tagged"));
    return tags;
  }

  @Test
  void enumerationDropsACaseCollidingRowWhoseTagDiffersInCase() {
    String stored = InlinePolicyNaming.nativeName(ROLE, "Foo");
    when(gateway.listPolicies(any()))
        .thenReturn(List.of(row("Custom", stored.replace("Foo", "foo"), markers(ROLE, "Foo"))));

    assertEquals(
        List.of(new OwnedPolicy(stored.replace("Foo", "foo"), "Foo")), reader.enumerateOwned(ROLE));

    when(gateway.listPolicies(any()))
        .thenReturn(List.of(row("Custom", stored.replace("Foo", "foo"), markers(ROLE, "bar"))));

    assertTrue(reader.enumerateOwned(ROLE).isEmpty());
  }

  @Test
  void enumerationOfNothingIsEmptyAndAFailedListPropagates() {
    when(gateway.listPolicies(any())).thenReturn(List.of());

    assertTrue(reader.enumerateOwned(ROLE).isEmpty());

    TeaException denied = tea("NoPermission", 403);
    when(gateway.listPolicies(any())).thenThrow(denied);

    assertSame(denied, assertThrows(TeaException.class, () -> reader.enumerateOwned(ROLE)));
    verifyNoMutation();
  }
}

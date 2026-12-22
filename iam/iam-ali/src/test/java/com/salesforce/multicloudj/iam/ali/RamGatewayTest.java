package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.aliyun.ram20150501.Client;
import com.aliyun.ram20150501.models.AttachPolicyToRoleRequest;
import com.aliyun.ram20150501.models.CreatePolicyRequest;
import com.aliyun.ram20150501.models.CreatePolicyVersionRequest;
import com.aliyun.ram20150501.models.CreateRoleRequest;
import com.aliyun.ram20150501.models.CreateRoleResponse;
import com.aliyun.ram20150501.models.CreateRoleResponseBody;
import com.aliyun.ram20150501.models.CreateRoleResponseBody.CreateRoleResponseBodyRole;
import com.aliyun.ram20150501.models.DeletePolicyRequest;
import com.aliyun.ram20150501.models.DeletePolicyVersionRequest;
import com.aliyun.ram20150501.models.DeleteRoleRequest;
import com.aliyun.ram20150501.models.DetachPolicyFromRoleRequest;
import com.aliyun.ram20150501.models.GetPolicyRequest;
import com.aliyun.ram20150501.models.GetPolicyResponse;
import com.aliyun.ram20150501.models.GetPolicyResponseBody;
import com.aliyun.ram20150501.models.GetPolicyResponseBody.GetPolicyResponseBodyDefaultPolicyVersion;
import com.aliyun.ram20150501.models.GetPolicyResponseBody.GetPolicyResponseBodyPolicy;
import com.aliyun.ram20150501.models.GetRoleRequest;
import com.aliyun.ram20150501.models.GetRoleResponse;
import com.aliyun.ram20150501.models.GetRoleResponseBody;
import com.aliyun.ram20150501.models.GetRoleResponseBody.GetRoleResponseBodyRole;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyRequest;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponse;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody;
import com.aliyun.ram20150501.models.ListPoliciesForRoleRequest;
import com.aliyun.ram20150501.models.ListPoliciesForRoleResponse;
import com.aliyun.ram20150501.models.ListPoliciesForRoleResponseBody;
import com.aliyun.ram20150501.models.ListPoliciesForRoleResponseBody.ListPoliciesForRoleResponseBodyPolicies;
import com.aliyun.ram20150501.models.ListPoliciesForRoleResponseBody.ListPoliciesForRoleResponseBodyPoliciesPolicy;
import com.aliyun.ram20150501.models.ListPoliciesRequest;
import com.aliyun.ram20150501.models.ListPoliciesResponse;
import com.aliyun.ram20150501.models.ListPoliciesResponseBody;
import com.aliyun.ram20150501.models.ListPoliciesResponseBody.ListPoliciesResponseBodyPolicies;
import com.aliyun.ram20150501.models.ListPoliciesResponseBody.ListPoliciesResponseBodyPoliciesPolicy;
import com.aliyun.ram20150501.models.ListPolicyVersionsRequest;
import com.aliyun.ram20150501.models.ListPolicyVersionsResponse;
import com.aliyun.ram20150501.models.ListPolicyVersionsResponseBody;
import com.aliyun.ram20150501.models.ListPolicyVersionsResponseBody.ListPolicyVersionsResponseBodyPolicyVersions;
import com.aliyun.ram20150501.models.ListPolicyVersionsResponseBody.ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion;
import com.aliyun.ram20150501.models.ListTagResourcesRequest;
import com.aliyun.ram20150501.models.ListTagResourcesResponse;
import com.aliyun.ram20150501.models.ListTagResourcesResponseBody;
import com.aliyun.ram20150501.models.ListTagResourcesResponseBody.ListTagResourcesResponseBodyTagResources;
import com.aliyun.ram20150501.models.UpdateRoleRequest;
import com.aliyun.tea.TeaException;
import com.aliyun.tea.TeaUnretryableException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.iam.ali.InlinePolicyNaming.PolicyTag;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

class RamGatewayTest {

  private Client client;
  private RamGateway gateway;

  @BeforeEach
  void setUp() {
    client = mock(Client.class);
    gateway = new RamGateway(client);
  }

  private static TeaException tea(String code, int status) {
    TeaException exception = new TeaException();
    exception.setCode(code);
    exception.setStatusCode(status);
    return exception;
  }

  private static CreateRoleResponse created(String arn) {
    return new CreateRoleResponse()
        .setBody(
            new CreateRoleResponseBody().setRole(new CreateRoleResponseBodyRole().setArn(arn)));
  }

  private static GetRoleResponse fetched(GetRoleResponseBodyRole role) {
    return new GetRoleResponse().setBody(new GetRoleResponseBody().setRole(role));
  }

  @Test
  void createRoleSendsOnlyTheFieldsThatAreSet() throws Exception {
    when(client.createRole(any())).thenReturn(created("acs:ram::1:role/r"));

    CreateRoleResponseBodyRole role = gateway.createRole("r", "{}", "desc", 7200L);

    ArgumentCaptor<CreateRoleRequest> captor = ArgumentCaptor.forClass(CreateRoleRequest.class);
    verify(client).createRole(captor.capture());
    CreateRoleRequest request = captor.getValue();
    assertEquals("r", request.getRoleName());
    assertEquals("{}", request.getAssumeRolePolicyDocument());
    assertEquals("desc", request.getDescription());
    assertEquals(7200L, request.getMaxSessionDuration());
    assertNull(request.getAllowConsoleLogin());
    assertNull(request.getTag());
    assertEquals("acs:ram::1:role/r", role.getArn());
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = {" ", "\t"})
  void createRoleOmitsBlankDescriptionAndUnsetDuration(String description) throws Exception {
    when(client.createRole(any())).thenReturn(created("arn"));

    gateway.createRole("r", "{}", description, null);

    ArgumentCaptor<CreateRoleRequest> captor = ArgumentCaptor.forClass(CreateRoleRequest.class);
    verify(client).createRole(captor.capture());
    assertNull(captor.getValue().getDescription());
    assertNull(captor.getValue().getMaxSessionDuration());
  }

  @Test
  void getRoleSendsTheRoleNameAndReturnsTheRole() throws Exception {
    GetRoleResponseBodyRole role =
        new GetRoleResponseBodyRole().setArn("acs:ram::1:role/r").setRoleName("r");
    when(client.getRole(any())).thenReturn(fetched(role));

    assertSame(role, gateway.getRole("r"));

    ArgumentCaptor<GetRoleRequest> captor = ArgumentCaptor.forClass(GetRoleRequest.class);
    verify(client).getRole(captor.capture());
    assertEquals("r", captor.getValue().getRoleName());
  }

  @Test
  void updateRoleSendsOnlyTheDifferingFields() throws Exception {
    gateway.updateRole("r", "{\"t\":1}", null, null);
    gateway.updateRole("r", null, 3600L, null);
    gateway.updateRole("r", null, null, "new desc");
    gateway.updateRole("r", "{}", 43200L, "d");

    ArgumentCaptor<UpdateRoleRequest> captor = ArgumentCaptor.forClass(UpdateRoleRequest.class);
    verify(client, times(4)).updateRole(captor.capture());
    UpdateRoleRequest trustOnly = captor.getAllValues().get(0);
    UpdateRoleRequest durationOnly = captor.getAllValues().get(1);
    UpdateRoleRequest descriptionOnly = captor.getAllValues().get(2);
    UpdateRoleRequest all = captor.getAllValues().get(3);

    assertEquals("{\"t\":1}", trustOnly.getNewAssumeRolePolicyDocument());
    assertNull(trustOnly.getNewMaxSessionDuration());
    assertNull(trustOnly.getNewDescription());
    assertNull(durationOnly.getNewAssumeRolePolicyDocument());
    assertEquals(3600L, durationOnly.getNewMaxSessionDuration());
    assertNull(durationOnly.getNewDescription());
    assertNull(descriptionOnly.getNewAssumeRolePolicyDocument());
    assertNull(descriptionOnly.getNewMaxSessionDuration());
    assertEquals("new desc", descriptionOnly.getNewDescription());
    assertEquals("{}", all.getNewAssumeRolePolicyDocument());
    assertEquals(43200L, all.getNewMaxSessionDuration());
    assertEquals("d", all.getNewDescription());
    captor.getAllValues().forEach(r -> assertEquals("r", r.getRoleName()));
  }

  @Test
  void deleteRoleIssuesExactlyOneDeleteRole() throws Exception {
    gateway.deleteRole("r");

    ArgumentCaptor<DeleteRoleRequest> captor = ArgumentCaptor.forClass(DeleteRoleRequest.class);
    verify(client).deleteRole(captor.capture());
    assertEquals("r", captor.getValue().getRoleName());
    verifyNoMoreInteractions(client);
  }

  @Test
  void teaExceptionReachesTheCallerUnwrappedAndRecognized() throws Exception {
    TeaException thrown = tea("EntityNotExist.Role", 404);
    when(client.getRole(any())).thenThrow(thrown);
    when(client.deleteRole(any())).thenThrow(tea("DeleteConflict.Role.Policy", 409));

    TeaException fromGet = assertThrows(TeaException.class, () -> gateway.getRole("r"));
    TeaException fromDelete = assertThrows(TeaException.class, () -> gateway.deleteRole("r"));

    assertSame(thrown, fromGet);
    assertTrue(RamErrorCodes.is(fromGet, "EntityNotExist.Role"));
    assertTrue(RamErrorCodes.is(fromDelete, "DeleteConflict.Role.Policy"));
  }

  @Test
  void teaUnretryableExceptionIsRethrownUnwrapped() throws Exception {
    TeaUnretryableException thrown = new TeaUnretryableException();
    when(client.createRole(any())).thenThrow(thrown);

    assertSame(
        thrown,
        assertThrows(
            TeaUnretryableException.class, () -> gateway.createRole("r", "{}", null, null)));
  }

  @Test
  void checkedExceptionIsWrappedInTheCarrierWithTheOriginalAsCause() throws Exception {
    IOException checked = new IOException("socket closed");
    when(client.getRole(any())).thenThrow(checked);
    when(client.updateRole(any())).thenThrow(checked);
    when(client.deleteRole(any())).thenThrow(checked);
    when(client.createRole(any())).thenThrow(checked);

    RamCallException fromGet = assertThrows(RamCallException.class, () -> gateway.getRole("r"));
    assertThrows(RamCallException.class, () -> gateway.updateRole("r", "{}", null, null));
    assertThrows(RamCallException.class, () -> gateway.deleteRole("r"));
    assertThrows(RamCallException.class, () -> gateway.createRole("r", "{}", null, null));

    assertSame(checked, fromGet.getCause());
  }

  @Test
  void otherRuntimeExceptionsAreNotWrapped() throws Exception {
    IllegalStateException thrown = new IllegalStateException("boom");
    when(client.getRole(any())).thenThrow(thrown);

    assertSame(thrown, assertThrows(IllegalStateException.class, () -> gateway.getRole("r")));
  }

  @Test
  void getRoleFailsClosedOnAnIncompleteResponse() throws Exception {
    when(client.getRole(any()))
        .thenReturn(null)
        .thenReturn(new GetRoleResponse())
        .thenReturn(new GetRoleResponse().setBody(new GetRoleResponseBody()));

    for (int i = 0; i < 3; i++) {
      UnknownException e = assertThrows(UnknownException.class, () -> gateway.getRole("secret-r"));
      assertFalse(e.getMessage().contains("secret-r"));
    }
  }

  @Test
  void createRoleFailsClosedOnAnIncompleteResponse() throws Exception {
    when(client.createRole(any()))
        .thenReturn(null)
        .thenReturn(new CreateRoleResponse())
        .thenReturn(new CreateRoleResponse().setBody(new CreateRoleResponseBody()));

    for (int i = 0; i < 3; i++) {
      assertThrows(UnknownException.class, () -> gateway.createRole("r", "{}", null, null));
    }
  }

  @Test
  void interruptedExceptionRestoresTheInterruptFlagAndIsWrapped() throws Exception {
    InterruptedException interrupted = new InterruptedException("stop");
    when(client.getRole(any())).thenThrow(interrupted);
    try {
      RamCallException e = assertThrows(RamCallException.class, () -> gateway.getRole("r"));

      assertSame(interrupted, e.getCause());
      assertTrue(Thread.interrupted());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void otherCheckedExceptionsDoNotSetTheInterruptFlag() throws Exception {
    when(client.getRole(any())).thenThrow(new IOException("closed"));

    assertThrows(RamCallException.class, () -> gateway.getRole("r"));

    assertFalse(Thread.interrupted());
  }

  private static final PolicyTag MANAGED = new PolicyTag("multicloudj-managed", "inline-policy");
  private static final PolicyTag ROLE = new PolicyTag("multicloudj-role", "r");

  private static ListPoliciesResponse policyPage(
      boolean truncated, String marker, String... names) {
    List<ListPoliciesResponseBodyPoliciesPolicy> rows = new ArrayList<>();
    for (String name : names) {
      rows.add(new ListPoliciesResponseBodyPoliciesPolicy().setPolicyName(name));
    }
    return new ListPoliciesResponse()
        .setBody(
            new ListPoliciesResponseBody()
                .setIsTruncated(truncated)
                .setMarker(marker)
                .setPolicies(new ListPoliciesResponseBodyPolicies().setPolicy(rows)));
  }

  private static ListTagResourcesResponse tagPage(String nextToken, String... names) {
    List<ListTagResourcesResponseBodyTagResources> rows = new ArrayList<>();
    for (String name : names) {
      rows.add(new ListTagResourcesResponseBodyTagResources().setResourceName(name));
    }
    return new ListTagResourcesResponse()
        .setBody(new ListTagResourcesResponseBody().setNextToken(nextToken).setTagResources(rows));
  }

  @Test
  void getPolicyAsksForTheCustomTypeAndReturnsTheBody() throws Exception {
    GetPolicyResponseBody body =
        new GetPolicyResponseBody()
            .setPolicy(new GetPolicyResponseBodyPolicy().setPolicyName("p").setPolicyType("Custom"))
            .setDefaultPolicyVersion(
                new GetPolicyResponseBodyDefaultPolicyVersion().setPolicyDocument("{}"));
    when(client.getPolicy(any())).thenReturn(new GetPolicyResponse().setBody(body));

    assertSame(body, gateway.getPolicy("p"));

    ArgumentCaptor<GetPolicyRequest> captor = ArgumentCaptor.forClass(GetPolicyRequest.class);
    verify(client).getPolicy(captor.capture());
    assertEquals("p", captor.getValue().getPolicyName());
    assertEquals("Custom", captor.getValue().getPolicyType());
  }

  @Test
  void getPolicyFailsClosedOnAnIncompleteResponse() throws Exception {
    when(client.getPolicy(any()))
        .thenReturn(null)
        .thenReturn(new GetPolicyResponse())
        .thenReturn(new GetPolicyResponse().setBody(new GetPolicyResponseBody()))
        .thenReturn(
            new GetPolicyResponse()
                .setBody(new GetPolicyResponseBody().setPolicy(new GetPolicyResponseBodyPolicy())));

    for (int i = 0; i < 4; i++) {
      assertThrows(UnknownException.class, () -> gateway.getPolicy("p"));
    }
  }

  @Test
  void createPolicySendsTheTagsAndDescriptionInTheSameCall() throws Exception {
    gateway.createPolicy("n", "{}", List.of(MANAGED, ROLE), "desc");

    ArgumentCaptor<CreatePolicyRequest> captor = ArgumentCaptor.forClass(CreatePolicyRequest.class);
    verify(client).createPolicy(captor.capture());
    CreatePolicyRequest request = captor.getValue();
    assertEquals("n", request.getPolicyName());
    assertEquals("{}", request.getPolicyDocument());
    assertEquals("desc", request.getDescription());
    assertEquals(2, request.getTag().size());
    assertEquals("multicloudj-managed", request.getTag().get(0).getKey());
    assertEquals("inline-policy", request.getTag().get(0).getValue());
    assertEquals("multicloudj-role", request.getTag().get(1).getKey());
    assertEquals("r", request.getTag().get(1).getValue());
  }

  @ParameterizedTest
  @NullAndEmptySource
  void createPolicyOmitsBlankDescriptionAndEmptyTags(String description) throws Exception {
    gateway.createPolicy("n", "{}", List.of(), description);

    ArgumentCaptor<CreatePolicyRequest> captor = ArgumentCaptor.forClass(CreatePolicyRequest.class);
    verify(client).createPolicy(captor.capture());
    assertNull(captor.getValue().getDescription());
    assertNull(captor.getValue().getTag());
  }

  @Test
  void createPolicyVersionSetsTheDefaultAndRotatesTheOldestNonDefault() throws Exception {
    gateway.createPolicyVersion("n", "{\"v\":2}");

    ArgumentCaptor<CreatePolicyVersionRequest> captor =
        ArgumentCaptor.forClass(CreatePolicyVersionRequest.class);
    verify(client).createPolicyVersion(captor.capture());
    CreatePolicyVersionRequest request = captor.getValue();
    assertEquals("n", request.getPolicyName());
    assertEquals("{\"v\":2}", request.getPolicyDocument());
    assertEquals(true, request.getSetAsDefault());
    assertEquals("DeleteOldestNonDefaultVersionWhenLimitExceeded", request.getRotateStrategy());
  }

  @Test
  void listPolicyVersionsAsksForTheCustomTypeAndToleratesAnEmptyBody() throws Exception {
    ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion version =
        new ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion().setVersionId("v1");
    when(client.listPolicyVersions(any()))
        .thenReturn(
            new ListPolicyVersionsResponse()
                .setBody(
                    new ListPolicyVersionsResponseBody()
                        .setPolicyVersions(
                            new ListPolicyVersionsResponseBodyPolicyVersions()
                                .setPolicyVersion(List.of(version)))))
        .thenReturn(new ListPolicyVersionsResponse().setBody(new ListPolicyVersionsResponseBody()));

    assertEquals(List.of(version), gateway.listPolicyVersions("n"));
    assertTrue(gateway.listPolicyVersions("n").isEmpty());

    ArgumentCaptor<ListPolicyVersionsRequest> captor =
        ArgumentCaptor.forClass(ListPolicyVersionsRequest.class);
    verify(client, times(2)).listPolicyVersions(captor.capture());
    assertEquals("n", captor.getValue().getPolicyName());
    assertEquals("Custom", captor.getValue().getPolicyType());
  }

  @Test
  void deletePolicyVersionSendsTheNameAndVersion() throws Exception {
    gateway.deletePolicyVersion("n", "v2");

    ArgumentCaptor<DeletePolicyVersionRequest> captor =
        ArgumentCaptor.forClass(DeletePolicyVersionRequest.class);
    verify(client).deletePolicyVersion(captor.capture());
    assertEquals("n", captor.getValue().getPolicyName());
    assertEquals("v2", captor.getValue().getVersionId());
  }

  @Test
  void deletePolicyAlwaysSendsCascadingDeleteFalse() throws Exception {
    gateway.deletePolicy("n");

    ArgumentCaptor<DeletePolicyRequest> captor = ArgumentCaptor.forClass(DeletePolicyRequest.class);
    verify(client).deletePolicy(captor.capture());
    assertEquals("n", captor.getValue().getPolicyName());
    assertEquals(false, captor.getValue().getCascadingDelete());
  }

  @Test
  void attachAndDetachSendTheRoleAndPolicyWithTheCustomType() throws Exception {
    gateway.attachPolicyToRole("r", "n");
    gateway.detachPolicyFromRole("r", "n");

    ArgumentCaptor<AttachPolicyToRoleRequest> attach =
        ArgumentCaptor.forClass(AttachPolicyToRoleRequest.class);
    ArgumentCaptor<DetachPolicyFromRoleRequest> detach =
        ArgumentCaptor.forClass(DetachPolicyFromRoleRequest.class);
    verify(client).attachPolicyToRole(attach.capture());
    verify(client).detachPolicyFromRole(detach.capture());
    assertEquals("r", attach.getValue().getRoleName());
    assertEquals("n", attach.getValue().getPolicyName());
    assertEquals("Custom", attach.getValue().getPolicyType());
    assertEquals("r", detach.getValue().getRoleName());
    assertEquals("n", detach.getValue().getPolicyName());
    assertEquals("Custom", detach.getValue().getPolicyType());
  }

  @Test
  void listPoliciesForRoleReturnsTheRowsAndToleratesNone() throws Exception {
    ListPoliciesForRoleResponseBodyPoliciesPolicy row =
        new ListPoliciesForRoleResponseBodyPoliciesPolicy().setPolicyName("n");
    when(client.listPoliciesForRole(any()))
        .thenReturn(
            new ListPoliciesForRoleResponse()
                .setBody(
                    new ListPoliciesForRoleResponseBody()
                        .setPolicies(
                            new ListPoliciesForRoleResponseBodyPolicies().setPolicy(List.of(row)))))
        .thenReturn(
            new ListPoliciesForRoleResponse().setBody(new ListPoliciesForRoleResponseBody()));

    assertEquals(List.of(row), gateway.listPoliciesForRole("r"));
    assertTrue(gateway.listPoliciesForRole("r").isEmpty());

    ArgumentCaptor<ListPoliciesForRoleRequest> captor =
        ArgumentCaptor.forClass(ListPoliciesForRoleRequest.class);
    verify(client, times(2)).listPoliciesForRole(captor.capture());
    assertEquals("r", captor.getValue().getRoleName());
  }

  @Test
  void listEntitiesForPolicyAsksForTheCustomTypeAndReturnsTheBody() throws Exception {
    ListEntitiesForPolicyResponseBody body = new ListEntitiesForPolicyResponseBody();
    when(client.listEntitiesForPolicy(any()))
        .thenReturn(new ListEntitiesForPolicyResponse().setBody(body));

    assertSame(body, gateway.listEntitiesForPolicy("n"));

    ArgumentCaptor<ListEntitiesForPolicyRequest> captor =
        ArgumentCaptor.forClass(ListEntitiesForPolicyRequest.class);
    verify(client).listEntitiesForPolicy(captor.capture());
    assertEquals("n", captor.getValue().getPolicyName());
    assertEquals("Custom", captor.getValue().getPolicyType());
  }

  @Test
  void listPoliciesFollowsTheMarkerAndSendsTheFilterOnEveryPage() throws Exception {
    when(client.listPolicies(any()))
        .thenReturn(policyPage(true, "m1", "a", "b"))
        .thenReturn(policyPage(true, "m2", "c"))
        .thenReturn(policyPage(false, null, "d"));

    List<ListPoliciesResponseBodyPoliciesPolicy> rows =
        gateway.listPolicies(List.of(MANAGED, ROLE));

    assertEquals(
        List.of("a", "b", "c", "d"),
        rows.stream().map(ListPoliciesResponseBodyPoliciesPolicy::getPolicyName).toList());
    ArgumentCaptor<ListPoliciesRequest> captor = ArgumentCaptor.forClass(ListPoliciesRequest.class);
    verify(client, times(3)).listPolicies(captor.capture());
    List<ListPoliciesRequest> requests = captor.getAllValues();
    assertNull(requests.get(0).getMarker());
    assertEquals("m1", requests.get(1).getMarker());
    assertEquals("m2", requests.get(2).getMarker());
    for (ListPoliciesRequest request : requests) {
      assertEquals("Custom", request.getPolicyType());
      assertEquals(1000, request.getMaxItems());
      assertEquals(2, request.getTag().size());
      assertEquals("multicloudj-managed", request.getTag().get(0).getKey());
      assertEquals("inline-policy", request.getTag().get(0).getValue());
      assertEquals("multicloudj-role", request.getTag().get(1).getKey());
      assertEquals("r", request.getTag().get(1).getValue());
    }
  }

  @Test
  void listPoliciesWithoutAFilterSendsNoTagsAndToleratesEmptyPages() throws Exception {
    when(client.listPolicies(any()))
        .thenReturn(new ListPoliciesResponse().setBody(new ListPoliciesResponseBody()));

    assertTrue(gateway.listPolicies(null).isEmpty());

    ArgumentCaptor<ListPoliciesRequest> captor = ArgumentCaptor.forClass(ListPoliciesRequest.class);
    verify(client).listPolicies(captor.capture());
    assertNull(captor.getValue().getTag());
  }

  @Test
  void listPoliciesKeepsRowsWithNullTags() throws Exception {
    when(client.listPolicies(any())).thenReturn(policyPage(false, null, "a"));

    List<ListPoliciesResponseBodyPoliciesPolicy> rows = gateway.listPolicies(List.of(MANAGED));

    assertEquals(1, rows.size());
    assertNull(rows.get(0).getTags());
  }

  private static ListPoliciesResponse unflaggedPage(String marker, String... names) {
    ListPoliciesResponse page = policyPage(false, marker, names);
    page.getBody().setIsTruncated(null);
    return page;
  }

  @Test
  void listPoliciesContinuesOnAMarkerEvenWhenTruncationIsNotReported() throws Exception {
    when(client.listPolicies(any()))
        .thenReturn(unflaggedPage("m1", "a"))
        .thenReturn(policyPage(true, "m2", "b"))
        .thenReturn(unflaggedPage(null, "c"));

    List<ListPoliciesResponseBodyPoliciesPolicy> rows = gateway.listPolicies(List.of(MANAGED));

    assertEquals(
        List.of("a", "b", "c"),
        rows.stream().map(ListPoliciesResponseBodyPoliciesPolicy::getPolicyName).toList());
    ArgumentCaptor<ListPoliciesRequest> captor = ArgumentCaptor.forClass(ListPoliciesRequest.class);
    verify(client, times(3)).listPolicies(captor.capture());
    assertEquals("m1", captor.getAllValues().get(1).getMarker());
    assertEquals("m2", captor.getAllValues().get(2).getMarker());
  }

  @Test
  void listPoliciesEndsOnAPageThatExplicitlyReportsItIsNotTruncated() throws Exception {
    when(client.listPolicies(any())).thenReturn(policyPage(false, "echoed", "a"));

    assertEquals(1, gateway.listPolicies(List.of(MANAGED)).size());
    verify(client, times(1)).listPolicies(any());
  }

  @Test
  void listPoliciesEndsWhenNeitherTruncationNorAMarkerIsReported() throws Exception {
    when(client.listPolicies(any())).thenReturn(unflaggedPage(null, "a"));

    assertEquals(1, gateway.listPolicies(List.of(MANAGED)).size());
    verify(client, times(1)).listPolicies(any());
  }

  @Test
  void listPoliciesFailsOnARepeatedMarkerEvenWhenTruncationIsNotReported() throws Exception {
    when(client.listPolicies(any()))
        .thenReturn(unflaggedPage("m1", "a"))
        .thenReturn(unflaggedPage("m1", "b"));

    assertThrows(UnknownException.class, () -> gateway.listPolicies(List.of(MANAGED)));
  }

  @Test
  void listPoliciesFailsInsteadOfReturningAPartialListAfterTheBoundWithoutTruncationFlags()
      throws Exception {
    AtomicInteger page = new AtomicInteger();
    when(client.listPolicies(any()))
        .thenAnswer(invocation -> unflaggedPage("m" + page.incrementAndGet(), "a"));

    assertThrows(UnknownException.class, () -> gateway.listPolicies(List.of(MANAGED)));
    verify(client, times(RamGateway.MAX_PAGES)).listPolicies(any());
  }

  @Test
  void listPoliciesFailsOnARepeatedMarker() throws Exception {
    when(client.listPolicies(any()))
        .thenReturn(policyPage(true, "m1", "a"))
        .thenReturn(policyPage(true, "m1", "b"));

    assertThrows(UnknownException.class, () -> gateway.listPolicies(List.of(MANAGED)));
  }

  @ParameterizedTest
  @NullAndEmptySource
  void listPoliciesFailsOnATruncatedPageWithoutAMarker(String marker) throws Exception {
    when(client.listPolicies(any())).thenReturn(policyPage(true, marker, "a"));

    assertThrows(UnknownException.class, () -> gateway.listPolicies(List.of(MANAGED)));
  }

  @Test
  void listPoliciesFailsInsteadOfReturningAPartialListAfterTheBound() throws Exception {
    AtomicInteger page = new AtomicInteger();
    when(client.listPolicies(any()))
        .thenAnswer(invocation -> policyPage(true, "m" + page.incrementAndGet(), "a"));

    assertThrows(UnknownException.class, () -> gateway.listPolicies(List.of(MANAGED)));
    verify(client, times(RamGateway.MAX_PAGES)).listPolicies(any());
  }

  @Test
  void listPoliciesAcceptsExactlyTheBoundNumberOfPages() throws Exception {
    AtomicInteger page = new AtomicInteger();
    when(client.listPolicies(any()))
        .thenAnswer(
            invocation -> {
              int n = page.incrementAndGet();
              return policyPage(n < RamGateway.MAX_PAGES, "m" + n, "a");
            });

    assertEquals(RamGateway.MAX_PAGES, gateway.listPolicies(List.of(MANAGED)).size());
  }

  @Test
  void listTagResourcesFollowsTheTokenForPolicyResources() throws Exception {
    when(client.listTagResources(any()))
        .thenReturn(tagPage("t1", "a"))
        .thenReturn(tagPage("t2", "b"))
        .thenReturn(tagPage(null, "c"));

    List<ListTagResourcesResponseBodyTagResources> rows = gateway.listTagResources(List.of("n"));

    assertEquals(
        List.of("a", "b", "c"),
        rows.stream().map(ListTagResourcesResponseBodyTagResources::getResourceName).toList());
    ArgumentCaptor<ListTagResourcesRequest> captor =
        ArgumentCaptor.forClass(ListTagResourcesRequest.class);
    verify(client, times(3)).listTagResources(captor.capture());
    assertNull(captor.getAllValues().get(0).getNextToken());
    assertEquals("t1", captor.getAllValues().get(1).getNextToken());
    assertEquals("t2", captor.getAllValues().get(2).getNextToken());
    for (ListTagResourcesRequest request : captor.getAllValues()) {
      assertEquals("policy", request.getResourceType());
      assertEquals(List.of("n"), request.getResourceNames());
    }
  }

  @ParameterizedTest
  @NullAndEmptySource
  void listTagResourcesStopsOnANullOrEmptyToken(String token) throws Exception {
    when(client.listTagResources(any())).thenReturn(tagPage(token, "a"));

    assertEquals(1, gateway.listTagResources(List.of("n")).size());
    verify(client, times(1)).listTagResources(any());
  }

  @Test
  void listTagResourcesToleratesAResponseWithNoRows() throws Exception {
    when(client.listTagResources(any()))
        .thenReturn(new ListTagResourcesResponse().setBody(new ListTagResourcesResponseBody()));

    assertTrue(gateway.listTagResources(List.of("n")).isEmpty());
  }

  @Test
  void listTagResourcesFailsOnARepeatedToken() throws Exception {
    when(client.listTagResources(any()))
        .thenReturn(tagPage("t1", "a"))
        .thenReturn(tagPage("t1", "b"));

    assertThrows(UnknownException.class, () -> gateway.listTagResources(List.of("n")));
  }

  @Test
  void listTagResourcesFailsInsteadOfReturningAPartialListAfterTheBound() throws Exception {
    AtomicInteger page = new AtomicInteger();
    when(client.listTagResources(any()))
        .thenAnswer(invocation -> tagPage("t" + page.incrementAndGet(), "a"));

    assertThrows(UnknownException.class, () -> gateway.listTagResources(List.of("n")));
    verify(client, times(RamGateway.MAX_PAGES)).listTagResources(any());
  }

  @Test
  void listCallsFailClosedOnAResponseWithoutABody() throws Exception {
    when(client.listPolicies(any())).thenReturn(null);
    when(client.listTagResources(any())).thenReturn(new ListTagResourcesResponse());
    when(client.listPoliciesForRole(any())).thenReturn(new ListPoliciesForRoleResponse());
    when(client.listPolicyVersions(any())).thenReturn(new ListPolicyVersionsResponse());
    when(client.listEntitiesForPolicy(any())).thenReturn(new ListEntitiesForPolicyResponse());

    assertThrows(UnknownException.class, () -> gateway.listPolicies(null));
    assertThrows(UnknownException.class, () -> gateway.listTagResources(List.of("n")));
    assertThrows(UnknownException.class, () -> gateway.listPoliciesForRole("r"));
    assertThrows(UnknownException.class, () -> gateway.listPolicyVersions("n"));
    assertThrows(UnknownException.class, () -> gateway.listEntitiesForPolicy("n"));
  }

  @Test
  void aTeaExceptionFromAPolicyCallReachesTheCallerUnwrapped() throws Exception {
    TeaException notFound = tea("EntityNotExist.Policy", 404);
    TeaException conflict = tea("DeleteConflict.Policy.Role", 409);
    TeaException throttled = tea("Throttling", 429);
    when(client.getPolicy(any())).thenThrow(notFound);
    when(client.deletePolicy(any())).thenThrow(conflict);
    when(client.listTagResources(any())).thenThrow(throttled);
    when(client.listPolicies(any())).thenThrow(throttled);

    assertSame(notFound, assertThrows(TeaException.class, () -> gateway.getPolicy("n")));
    assertSame(conflict, assertThrows(TeaException.class, () -> gateway.deletePolicy("n")));
    assertSame(
        throttled, assertThrows(TeaException.class, () -> gateway.listTagResources(List.of("n"))));
    assertSame(throttled, assertThrows(TeaException.class, () -> gateway.listPolicies(null)));
    assertTrue(RamErrorCodes.is(notFound, "EntityNotExist.Policy"));
  }

  @Test
  void aCheckedExceptionFromAPolicyCallIsCarriedInTheUncheckedCarrier() throws Exception {
    IOException checked = new IOException("closed");
    when(client.createPolicy(any())).thenThrow(checked);
    when(client.attachPolicyToRole(any())).thenThrow(checked);

    assertSame(
        checked,
        assertThrows(
                RamCallException.class, () -> gateway.createPolicy("n", "{}", List.of(), null))
            .getCause());
    assertSame(
        checked,
        assertThrows(RamCallException.class, () -> gateway.attachPolicyToRole("r", "n"))
            .getCause());
  }
}

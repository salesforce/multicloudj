package com.salesforce.multicloudj.iam.ali;

import com.aliyun.ram20150501.Client;
import com.aliyun.ram20150501.models.AttachPolicyToRoleRequest;
import com.aliyun.ram20150501.models.CreatePolicyRequest;
import com.aliyun.ram20150501.models.CreatePolicyRequest.CreatePolicyRequestTag;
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
import com.aliyun.ram20150501.models.ListPoliciesForRoleResponseBody.ListPoliciesForRoleResponseBodyPoliciesPolicy;
import com.aliyun.ram20150501.models.ListPoliciesRequest;
import com.aliyun.ram20150501.models.ListPoliciesRequest.ListPoliciesRequestTag;
import com.aliyun.ram20150501.models.ListPoliciesResponse;
import com.aliyun.ram20150501.models.ListPoliciesResponseBody;
import com.aliyun.ram20150501.models.ListPoliciesResponseBody.ListPoliciesResponseBodyPoliciesPolicy;
import com.aliyun.ram20150501.models.ListPolicyVersionsRequest;
import com.aliyun.ram20150501.models.ListPolicyVersionsResponse;
import com.aliyun.ram20150501.models.ListPolicyVersionsResponseBody;
import com.aliyun.ram20150501.models.ListPolicyVersionsResponseBody.ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion;
import com.aliyun.ram20150501.models.ListTagResourcesRequest;
import com.aliyun.ram20150501.models.ListTagResourcesResponse;
import com.aliyun.ram20150501.models.ListTagResourcesResponseBody;
import com.aliyun.ram20150501.models.ListTagResourcesResponseBody.ListTagResourcesResponseBodyTagResources;
import com.aliyun.ram20150501.models.UpdateRoleRequest;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.iam.ali.InlinePolicyNaming.PolicyTag;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;

/**
 * Typed wrapper over the RAM client and the only class that knows the native request and response
 * models. It holds no ownership or business logic.
 */
class RamGateway {

  /** Upper bound on pages followed by a paging loop, so a misbehaving service cannot spin it. */
  static final int MAX_PAGES = 100;

  private static final String CUSTOM = "Custom";
  private static final String POLICY_RESOURCE_TYPE = "policy";
  private static final int LIST_POLICIES_PAGE_SIZE = 1000;
  private static final String ROTATE_OLDEST_NON_DEFAULT =
      "DeleteOldestNonDefaultVersionWhenLimitExceeded";

  private final Client client;

  RamGateway(Client client) {
    this.client = client;
  }

  /** Creates a role; a blank description and a null duration are left out of the request. */
  CreateRoleResponseBodyRole createRole(
      String roleName, String trustDocument, String description, Long maxSessionDuration) {
    CreateRoleRequest request =
        new CreateRoleRequest().setRoleName(roleName).setAssumeRolePolicyDocument(trustDocument);
    if (StringUtils.isNotBlank(description)) {
      request.setDescription(description);
    }
    if (maxSessionDuration != null) {
      request.setMaxSessionDuration(maxSessionDuration);
    }
    CreateRoleResponse response = invoke(() -> client.createRole(request));
    CreateRoleResponseBody body = response == null ? null : response.getBody();
    return requirePresent(body == null ? null : body.getRole());
  }

  GetRoleResponseBodyRole getRole(String roleName) {
    GetRoleRequest request = new GetRoleRequest().setRoleName(roleName);
    GetRoleResponse response = invoke(() -> client.getRole(request));
    GetRoleResponseBody body = response == null ? null : response.getBody();
    return requirePresent(body == null ? null : body.getRole());
  }

  /** Updates only the fields that are non-null (and, for the description, non-blank). */
  void updateRole(
      String roleName, String newTrustDocument, Long newMaxSessionDuration, String newDescription) {
    UpdateRoleRequest request = new UpdateRoleRequest().setRoleName(roleName);
    if (newTrustDocument != null) {
      request.setNewAssumeRolePolicyDocument(newTrustDocument);
    }
    if (newMaxSessionDuration != null) {
      request.setNewMaxSessionDuration(newMaxSessionDuration);
    }
    if (StringUtils.isNotBlank(newDescription)) {
      request.setNewDescription(newDescription);
    }
    invoke(() -> client.updateRole(request));
  }

  void deleteRole(String roleName) {
    DeleteRoleRequest request = new DeleteRoleRequest().setRoleName(roleName);
    invoke(() -> client.deleteRole(request));
  }

  /** Reads a Custom policy; the response must carry the policy and its default version. */
  GetPolicyResponseBody getPolicy(String policyName) {
    GetPolicyRequest request =
        new GetPolicyRequest().setPolicyName(policyName).setPolicyType(CUSTOM);
    GetPolicyResponse response = invoke(() -> client.getPolicy(request));
    GetPolicyResponseBody body = response == null ? null : response.getBody();
    if (body == null || body.getPolicy() == null || body.getDefaultPolicyVersion() == null) {
      throw new UnknownException("RAM returned a response without the policy");
    }
    return body;
  }

  /** Creates a Custom policy with its tags in the same call; a blank description is left out. */
  void createPolicy(
      String policyName, String document, List<PolicyTag> tags, String description) {
    CreatePolicyRequest request =
        new CreatePolicyRequest().setPolicyName(policyName).setPolicyDocument(document);
    if (StringUtils.isNotBlank(description)) {
      request.setDescription(description);
    }
    if (tags != null && !tags.isEmpty()) {
      List<CreatePolicyRequestTag> nativeTags = new ArrayList<>();
      for (PolicyTag tag : tags) {
        nativeTags.add(new CreatePolicyRequestTag().setKey(tag.key()).setValue(tag.value()));
      }
      request.setTag(nativeTags);
    }
    invoke(() -> client.createPolicy(request));
  }

  /** Adds a version and makes it the default, rotating out the oldest non-default at the cap. */
  void createPolicyVersion(String policyName, String document) {
    CreatePolicyVersionRequest request =
        new CreatePolicyVersionRequest()
            .setPolicyName(policyName)
            .setPolicyDocument(document)
            .setSetAsDefault(true)
            .setRotateStrategy(ROTATE_OLDEST_NON_DEFAULT);
    invoke(() -> client.createPolicyVersion(request));
  }

  List<ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion> listPolicyVersions(
      String policyName) {
    ListPolicyVersionsRequest request =
        new ListPolicyVersionsRequest().setPolicyName(policyName).setPolicyType(CUSTOM);
    ListPolicyVersionsResponse response = invoke(() -> client.listPolicyVersions(request));
    ListPolicyVersionsResponseBody body = requireBody(response == null ? null : response.getBody());
    if (body.getPolicyVersions() == null || body.getPolicyVersions().getPolicyVersion() == null) {
      return List.of();
    }
    return body.getPolicyVersions().getPolicyVersion();
  }

  void deletePolicyVersion(String policyName, String versionId) {
    DeletePolicyVersionRequest request =
        new DeletePolicyVersionRequest().setPolicyName(policyName).setVersionId(versionId);
    invoke(() -> client.deletePolicyVersion(request));
  }

  /** Deletes a policy without cascading; there is deliberately no way to request a cascade. */
  void deletePolicy(String policyName) {
    DeletePolicyRequest request =
        new DeletePolicyRequest().setPolicyName(policyName).setCascadingDelete(false);
    invoke(() -> client.deletePolicy(request));
  }

  void attachPolicyToRole(String roleName, String policyName) {
    AttachPolicyToRoleRequest request =
        new AttachPolicyToRoleRequest()
            .setRoleName(roleName)
            .setPolicyName(policyName)
            .setPolicyType(CUSTOM);
    invoke(() -> client.attachPolicyToRole(request));
  }

  void detachPolicyFromRole(String roleName, String policyName) {
    DetachPolicyFromRoleRequest request =
        new DetachPolicyFromRoleRequest()
            .setRoleName(roleName)
            .setPolicyName(policyName)
            .setPolicyType(CUSTOM);
    invoke(() -> client.detachPolicyFromRole(request));
  }

  /** Policies attached to the role, of every type; the call has no paging fields. */
  List<ListPoliciesForRoleResponseBodyPoliciesPolicy> listPoliciesForRole(String roleName) {
    ListPoliciesForRoleRequest request = new ListPoliciesForRoleRequest().setRoleName(roleName);
    ListPoliciesForRoleResponse response = invoke(() -> client.listPoliciesForRole(request));
    ListPoliciesForRoleResponseBody body =
        requireBody(response == null ? null : response.getBody());
    if (body.getPolicies() == null || body.getPolicies().getPolicy() == null) {
      return List.of();
    }
    return body.getPolicies().getPolicy();
  }

  ListEntitiesForPolicyResponseBody listEntitiesForPolicy(String policyName) {
    ListEntitiesForPolicyRequest request =
        new ListEntitiesForPolicyRequest().setPolicyName(policyName).setPolicyType(CUSTOM);
    ListEntitiesForPolicyResponse response = invoke(() -> client.listEntitiesForPolicy(request));
    return requireBody(response == null ? null : response.getBody());
  }

  /**
   * Lists every Custom policy carrying all of the given tags (no filter when null or empty),
   * following the marker. A page that carries a marker continues the list unless it explicitly
   * reports that it is not truncated, so a missing truncation flag never ends the list early. Fails
   * instead of returning a partial list.
   */
  List<ListPoliciesResponseBodyPoliciesPolicy> listPolicies(List<PolicyTag> tagFilter) {
    List<ListPoliciesRequestTag> nativeFilter = new ArrayList<>();
    if (tagFilter != null) {
      for (PolicyTag tag : tagFilter) {
        nativeFilter.add(new ListPoliciesRequestTag().setKey(tag.key()).setValue(tag.value()));
      }
    }
    List<ListPoliciesResponseBodyPoliciesPolicy> rows = new ArrayList<>();
    Set<String> seenMarkers = new HashSet<>();
    String marker = null;
    for (int page = 1; page <= MAX_PAGES; page++) {
      ListPoliciesRequest request =
          new ListPoliciesRequest().setPolicyType(CUSTOM).setMaxItems(LIST_POLICIES_PAGE_SIZE);
      if (!nativeFilter.isEmpty()) {
        request.setTag(nativeFilter);
      }
      if (marker != null) {
        request.setMarker(marker);
      }
      ListPoliciesResponse response = invoke(() -> client.listPolicies(request));
      ListPoliciesResponseBody body = requireBody(response == null ? null : response.getBody());
      if (body.getPolicies() != null && body.getPolicies().getPolicy() != null) {
        rows.addAll(body.getPolicies().getPolicy());
      }
      Boolean truncated = body.getIsTruncated();
      if (Boolean.FALSE.equals(truncated)) {
        return rows;
      }
      marker = body.getMarker();
      if (StringUtils.isEmpty(marker)) {
        if (Boolean.TRUE.equals(truncated)) {
          throw new UnknownException("RAM returned a truncated policy list without a marker");
        }
        return rows;
      }
      if (!seenMarkers.add(marker)) {
        throw new UnknownException("RAM returned a repeated policy list marker");
      }
    }
    throw new UnknownException("RAM policy list exceeded " + MAX_PAGES + " pages");
  }

  /** Lists the tag rows of the named policies, following the next token. Never partial. */
  List<ListTagResourcesResponseBodyTagResources> listTagResources(List<String> policyNames) {
    List<ListTagResourcesResponseBodyTagResources> rows = new ArrayList<>();
    Set<String> seenTokens = new HashSet<>();
    String token = null;
    for (int page = 1; page <= MAX_PAGES; page++) {
      ListTagResourcesRequest request =
          new ListTagResourcesRequest()
              .setResourceType(POLICY_RESOURCE_TYPE)
              .setResourceNames(policyNames);
      if (token != null) {
        request.setNextToken(token);
      }
      ListTagResourcesResponse response = invoke(() -> client.listTagResources(request));
      ListTagResourcesResponseBody body = requireBody(response == null ? null : response.getBody());
      if (body.getTagResources() != null) {
        rows.addAll(body.getTagResources());
      }
      token = body.getNextToken();
      if (StringUtils.isEmpty(token)) {
        return rows;
      }
      if (!seenTokens.add(token)) {
        throw new UnknownException("RAM returned a repeated tag list token");
      }
    }
    throw new UnknownException("RAM tag list exceeded " + MAX_PAGES + " pages");
  }

  /** A response without a body is never treated as an empty result. */
  private static <T> T requireBody(T body) {
    if (body == null) {
      throw new UnknownException("RAM returned a response without a body");
    }
    return body;
  }

  /** A response without the role it must carry is never treated as success. */
  private static <T> T requirePresent(T role) {
    if (role == null) {
      throw new UnknownException("RAM returned a response without a role");
    }
    return role;
  }

  /** The RAM client throws unchecked exceptions for service failures; only checked ones wrap. */
  private static <T> T invoke(RamCall<T> call) {
    try {
      return call.run();
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new RamCallException(e);
    }
  }

  @FunctionalInterface
  private interface RamCall<T> {
    T run() throws Exception;
  }
}

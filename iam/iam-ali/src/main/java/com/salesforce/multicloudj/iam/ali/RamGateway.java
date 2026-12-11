package com.salesforce.multicloudj.iam.ali;

import com.aliyun.ram20150501.Client;
import com.aliyun.ram20150501.models.CreateRoleRequest;
import com.aliyun.ram20150501.models.CreateRoleResponse;
import com.aliyun.ram20150501.models.CreateRoleResponseBody;
import com.aliyun.ram20150501.models.CreateRoleResponseBody.CreateRoleResponseBodyRole;
import com.aliyun.ram20150501.models.DeleteRoleRequest;
import com.aliyun.ram20150501.models.GetRoleRequest;
import com.aliyun.ram20150501.models.GetRoleResponse;
import com.aliyun.ram20150501.models.GetRoleResponseBody;
import com.aliyun.ram20150501.models.GetRoleResponseBody.GetRoleResponseBodyRole;
import com.aliyun.ram20150501.models.UpdateRoleRequest;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import org.apache.commons.lang3.StringUtils;

/**
 * Typed wrapper over the RAM client and the only class that knows the native request and response
 * models. It holds no ownership or business logic.
 */
class RamGateway {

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

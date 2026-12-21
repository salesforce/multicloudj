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
import com.aliyun.tea.TeaException;
import com.aliyun.tea.TeaUnretryableException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import java.io.IOException;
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
}

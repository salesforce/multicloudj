package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.aliyun.ram20150501.Client;
import com.aliyun.ram20150501.models.GetRoleRequest;
import com.aliyun.tea.TeaException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ResourceConflictException;
import com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.iam.client.IamClient;
import com.salesforce.multicloudj.iam.driver.AbstractIam;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.util.ServiceLoader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class AliIamTest {

  @Test
  void providerIdIsAli() {
    assertEquals("ali", new AliIam().getProviderId());
    assertEquals("ali", new AliIam.Builder().build().getProviderId());
  }

  @Test
  void builderReturnsAliBuilder() {
    assertEquals(AliIam.Builder.class, new AliIam().builder().getClass());
  }

  @Test
  void serviceLoaderDiscoversAliIam() {
    boolean found = false;
    for (AbstractIam provider : ServiceLoader.load(AbstractIam.class)) {
      found |= provider instanceof AliIam;
    }
    assertTrue(found);
    assertDoesNotThrow(() -> IamClient.builder("ali"));
  }

  @Test
  void injectedClientIsRetained() {
    Client client = mock(Client.class);
    AliIam iam = new AliIam.Builder().withRamClient(client).build();
    assertSame(client, iam.getRamClient());
    verifyNoInteractions(client);
  }

  @Test
  void clientIsConstructedWhenNoneIsInjected() {
    assertNotNull(
        new AliIam.Builder()
            .withCredentialsOverrider(
                new CredentialsOverrider.Builder(CredentialsType.SESSION)
                    .withSessionCredentials(new StsCredentials("id", "secret", null))
                    .build())
            .build()
            .getRamClient());
  }

  @Test
  void injectedClientSuppressesConstructionAndCredentialValidation() {
    Client client = mock(Client.class);
    AliIam iam =
        new AliIam.Builder()
            .withRamClient(client)
            .withEndpoint(URI.create("not-a-valid-endpoint"))
            .withCredentialsOverrider(
                new CredentialsOverrider.Builder(CredentialsType.ASSUME_ROLE).build())
            .build();

    assertSame(client, iam.getRamClient());
  }

  @Test
  void unsupportedCredentialsFailBuildWhenNoClientIsInjected() {
    AliIam.Builder builder =
        new AliIam.Builder()
            .withCredentialsOverrider(
                new CredentialsOverrider.Builder(CredentialsType.ASSUME_ROLE).build());

    assertThrows(UnSupportedOperationException.class, builder::build);
  }

  @Test
  void closeIsIdempotentWithAndWithoutInjectedClient() {
    Client client = mock(Client.class);
    AliIam withClient = new AliIam.Builder().withRamClient(client).build();
    AliIam withoutClient = new AliIam.Builder().build();
    assertDoesNotThrow(
        () -> {
          withClient.close();
          withClient.close();
          withoutClient.close();
          withoutClient.close();
        });
    verifyNoInteractions(client);
  }

  private static AliIam newIam() {
    return new AliIam.Builder().build();
  }

  private static TeaException tea(String code, int status) {
    TeaException exception = new TeaException();
    exception.setCode(code);
    exception.setStatusCode(status);
    return exception;
  }

  @Test
  void mapExceptionReturnsSubstrateExceptionUnchanged() {
    InvalidArgumentException original = new InvalidArgumentException("bad");
    assertSame(original, newIam().mapException(original));
  }

  @Test
  void mapExceptionClassifiesTeaExceptionThrownByMockedClient() throws Exception {
    Client client = mock(Client.class);
    TeaException thrown = tea("EntityNotExist.Role", 404);
    when(client.getRole(any())).thenThrow(thrown);

    RuntimeException caught =
        assertThrows(RuntimeException.class, () -> client.getRole(new GetRoleRequest()));
    SubstrateSdkException mapped = newIam().mapException(caught);

    assertEquals(ResourceNotFoundException.class, mapped.getClass());
    assertSame(thrown, mapped.getCause());
    assertFalse(mapped.isRetryable());
  }

  @Test
  void mapExceptionClassifiesTeaExceptionInsideCarrierAndDeeperChain() {
    TeaException thrown = tea("LimitExceeded.Role.Policy", 409);
    SubstrateSdkException viaCarrier = newIam().mapException(new RamCallException(thrown));
    SubstrateSdkException viaChain =
        newIam().mapException(new RuntimeException(new IllegalStateException(thrown)));

    assertEquals(ResourceExhaustedException.class, viaCarrier.getClass());
    assertEquals(ResourceExhaustedException.class, viaChain.getClass());
    assertFalse(viaCarrier.isRetryable());
  }

  @Test
  void mapExceptionBeyondDepthBoundIsUnknown() {
    Throwable chain = tea("EntityNotExist.Role", 404);
    for (int i = 0; i < 8; i++) {
      chain = new RuntimeException(chain);
    }
    assertEquals(UnknownException.class, newIam().mapException(chain).getClass());
  }

  @Test
  void mapExceptionPlainRuntimeExceptionIsUnknown() {
    RuntimeException original = new RuntimeException("boom");
    SubstrateSdkException mapped = newIam().mapException(original);
    assertEquals(UnknownException.class, mapped.getClass());
    assertSame(original, mapped.getCause());
  }

  @Test
  void mapExceptionCodelessTeaChainIsUnknownWithStatusHint() {
    SubstrateSdkException mapped = newIam().mapException(new RamCallException(tea(null, 407)));
    assertEquals(UnknownException.class, mapped.getClass());
    assertFalse(mapped.isRetryable());
  }

  @ParameterizedTest
  @CsvSource({
    "LimitExceeded.Role.Policy,409,false",
    "DeleteConflict.Policy.Role,409,false",
    "EntityNotExist.Role,404,false",
    "InvalidParameter,400,false",
    "InternalError,500,true",
    "InternalError,429,true"
  })
  void mapExceptionRetryHintComesFromStatusForNonThrottlingCodes(
      String code, int status, boolean retryable) {
    SubstrateSdkException mapped = newIam().mapException(tea(code, status));
    assertEquals(retryable, mapped.isRetryable());
  }

  @ParameterizedTest
  @CsvSource({
    "Throttling,400",
    "Throttling,403",
    "Throttling,409",
    "Throttling,429",
    "Throttling,503",
    "Throttling.User,400",
    "Throttling.User,429",
    "Throttling.User,503"
  })
  void mapExceptionThrottlingIsRetryableRegardlessOfStatus(String code, int status) {
    SubstrateSdkException mapped = newIam().mapException(tea(code, status));
    assertEquals(ResourceExhaustedException.class, mapped.getClass());
    assertTrue(mapped.isRetryable());
  }

  @Test
  void mapExceptionThrottlingInsideCarrierIsRetryable() {
    SubstrateSdkException mapped =
        newIam().mapException(new RamCallException(new Exception(tea("Throttling.Api", 400))));
    assertTrue(mapped.isRetryable());
  }

  @Test
  void mapExceptionConflictAndLimitAreNotRetryable() {
    SubstrateSdkException conflict = newIam().mapException(tea("DeleteConflict.Policy.Role", 409));
    SubstrateSdkException limit = newIam().mapException(tea("LimitExceeded.Role.Policy", 409));
    assertEquals(ResourceConflictException.class, conflict.getClass());
    assertFalse(conflict.isRetryable());
    assertEquals(ResourceExhaustedException.class, limit.getClass());
    assertFalse(limit.isRetryable());
  }

  @Test
  void mapExceptionTransportTimeoutIsRetryable() {
    SubstrateSdkException read =
        newIam().mapException(new RuntimeException(new SocketTimeoutException("Read timed out")));
    SubstrateSdkException connect =
        newIam()
            .mapException(new RamCallException(new ConnectException("Connect timed out")));

    assertEquals(UnknownException.class, read.getClass());
    assertTrue(read.isRetryable());
    assertEquals(UnknownException.class, connect.getClass());
    assertTrue(connect.isRetryable());
  }

  @Test
  void mapExceptionTeaExceptionWinsOverTimeoutHint() {
    TeaException tea = tea("InvalidParameter", 400);
    tea.initCause(new SocketTimeoutException("x"));
    assertFalse(newIam().mapException(tea).isRetryable());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "InvalidAccessKeyId.NotFound",
        "InvalidSecurityToken.Expired",
        "SignatureDoesNotMatch",
        "Forbidden.RAM",
        "NoPermission",
        "AuthenticationFail"
      })
  void mapExceptionAuthCodesAreUnauthorized(String code) {
    assertEquals(UnAuthorizedException.class, newIam().mapException(tea(code, 403)).getClass());
  }
}

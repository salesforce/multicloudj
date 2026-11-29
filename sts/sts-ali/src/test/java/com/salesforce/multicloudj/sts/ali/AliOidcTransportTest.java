package com.salesforce.multicloudj.sts.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.aliyuncs.DefaultAcsClient;
import com.aliyuncs.http.FormatType;
import com.aliyuncs.http.HttpRequest;
import com.aliyuncs.http.HttpResponse;
import com.aliyuncs.http.IHttpClient;
import com.aliyuncs.http.MethodType;
import com.salesforce.multicloudj.sts.model.AssumeRoleWebIdentityRequest;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class AliOidcTransportTest {
  @Test
  void federationUsesAnonymousPostWithTokenOnlyInBody() throws Exception {
    AliSts sts = new AliSts.Builder().withRegion("cn-hangzhou").build();
    var field = AliSts.class.getDeclaredField("oidcClient");
    field.setAccessible(true);
    DefaultAcsClient transport = (DefaultAcsClient) field.get(sts);
    var http = mock(IHttpClient.class);
    transport.setHttpClient(http);
    when(http.syncInvoke(any()))
        .thenAnswer(
            invocation -> {
              HttpRequest request = invocation.getArgument(0);
              assertTrue(request.getSysUrl().startsWith("https://sts.cn-hangzhou.aliyuncs.com/"));
              assertFalse(request.getSysUrl().contains("OIDCToken"));
              assertFalse(request.getSysUrl().contains("identity-token"));
              assertFalse(request.getSysUrl().contains("AccessKeyId="));
              assertEquals(MethodType.POST, request.getSysMethod());
              assertTrue(
                  new String(request.getHttpContent(), StandardCharsets.UTF_8)
                      .contains("OIDCToken=identity-token"));
              HttpResponse response = new HttpResponse();
              response.setStatus(200);
              response.setHttpContent(
                  ("{\"Credentials\":{\"AccessKeyId\":\"access\","
                          + "\"AccessKeySecret\":\"secret\",\"SecurityToken\":\"session\","
                          + "\"Expiration\":\"2099-01-01T00:00:00Z\"}}")
                      .getBytes(StandardCharsets.UTF_8),
                  "UTF-8",
                  FormatType.JSON);
              return response;
            });
    try {
      var credentials =
          sts.getSTSCredentialsWithAssumeRoleWebIdentity(
              AssumeRoleWebIdentityRequest.builder()
                  .role("role")
                  .webIdentityProviderArn("provider")
                  .webIdentityToken("identity-token")
                  .sessionName("session")
                  .expiration(3600)
                  .build());
      assertEquals("access", credentials.getAccessKeyId());
      assertEquals(Instant.parse("2099-01-01T00:00:00Z"), credentials.getExpiration());
      verify(http).syncInvoke(any());
    } finally {
      transport.shutdown();
    }
  }

  @Test
  void bodyPlacementPreservesRequestTimeoutsAndOtherFields() {
    var request = new AliSts.BodyOidcRequest();
    request.setOIDCToken("sensitive");
    request.setRoleArn("role");
    request.setSysConnectTimeout(123);
    request.setSysReadTimeout(456);
    assertFalse(request.getSysQueryParameters().containsKey("OIDCToken"));
    assertEquals("sensitive", request.getSysBodyParameters().get("OIDCToken"));
    assertEquals("role", request.getSysQueryParameters().get("RoleArn"));
    assertEquals(123, request.getSysConnectTimeout());
    assertEquals(456, request.getSysReadTimeout());
  }
}

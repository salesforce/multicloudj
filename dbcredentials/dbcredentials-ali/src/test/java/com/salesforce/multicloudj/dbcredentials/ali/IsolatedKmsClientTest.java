package com.salesforce.multicloudj.dbcredentials.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.aliyun.kms20160120.models.GetSecretValueRequest;
import com.aliyun.tea.TeaException;
import com.aliyun.teaopenapi.models.Config;
import com.aliyun.teautil.models.RuntimeOptions;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class IsolatedKmsClientTest {
  private Config config(int port) {
    return new Config()
        .setProtocol("http")
        .setEndpoint("127.0.0.1:" + port)
        .setRegionId("cn-hangzhou")
        .setAccessKeyId("fixture-access")
        .setAccessKeySecret("fixture-secret")
        .setSecurityToken("fixture-session")
        .setType("sts");
  }

  @Test
  void serializesAndSignsWithSdkWithoutUsingGlobalHttpClients() throws Exception {
    var shared = new HashMap<>(com.aliyun.tea.okhttp.ClientHelper.clients);
    var nonces = new HashSet<String>();
    var received = new AtomicInteger();
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          try {
            assertEquals("POST", exchange.getRequestMethod());
            assertNull(exchange.getRequestURI().getQuery());
            Map<String, String> parameters = new HashMap<>();
            for (String pair :
                new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)
                    .split("&")) {
              String[] parts = pair.split("=", 2);
              parameters.put(
                  URLDecoder.decode(parts[0], StandardCharsets.UTF_8),
                  URLDecoder.decode(parts[1], StandardCharsets.UTF_8));
            }
            assertEquals("GetSecretValue", parameters.get("Action"));
            assertEquals("ACSCurrent", parameters.get("VersionStage"));
            assertEquals("private-secret", parameters.get("SecretName"));
            String suffix = received.get() == 0 ? "" : "-rotated";
            assertEquals("fixture-access" + suffix, parameters.get("AccessKeyId"));
            assertEquals("fixture-session" + suffix, parameters.get("SecurityToken"));
            assertTrue(nonces.add(parameters.get("SignatureNonce")));
            String signature = parameters.remove("Signature");
            assertEquals(
                com.aliyun.openapiutil.Client.getRPCSignature(
                    parameters, "POST", "fixture-secret" + suffix),
                signature);
            received.incrementAndGet();
            byte[] body =
                "{\"SecretData\":\"fixture-data\",\"VersionId\":\"v1\"}"
                    .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
          } catch (Exception e) {
            throw new java.io.IOException(e);
          } finally {
            exchange.close();
          }
        });
    server.start();
    try {
      var identity = org.mockito.Mockito.mock(com.aliyun.credentials.Client.class);
      org.mockito.Mockito.when(identity.getCredential())
          .thenReturn(
              com.aliyun.credentials.models.CredentialModel.builder()
                  .accessKeyId("fixture-access")
                  .accessKeySecret("fixture-secret")
                  .securityToken("fixture-session")
                  .type("sts")
                  .build(),
              com.aliyun.credentials.models.CredentialModel.builder()
                  .accessKeyId("fixture-access-rotated")
                  .accessKeySecret("fixture-secret-rotated")
                  .securityToken("fixture-session-rotated")
                  .type("sts")
                  .build());
      var client =
          new IsolatedKmsClient(
              config(server.getAddress().getPort())
                  .setAccessKeyId(null)
                  .setAccessKeySecret(null)
                  .setSecurityToken(null)
                  .setCredential(identity));
      for (int i = 0; i < 2; i++) {
        var response =
            client.getSecretValueWithOptions(
                new GetSecretValueRequest()
                    .setSecretName("private-secret")
                    .setVersionStage("ACSCurrent"),
                new RuntimeOptions().setAutoretry(false).setReadTimeout(2000));
        assertEquals("v1", response.getBody().getVersionId());
      }
      assertEquals(2, received.get());
      org.mockito.Mockito.verify(identity, org.mockito.Mockito.times(2)).getCredential();
      assertEquals(shared, com.aliyun.tea.okhttp.ClientHelper.clients);
    } finally {
      server.stop(0);
    }
  }

  @Test
  void rejectsRedirectsWithoutSendingCredentialsToTheDestination() throws Exception {
    var followed = new AtomicInteger();
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          exchange
              .getResponseHeaders()
              .set(
                  "Location", "http://127.0.0.1:" + server.getAddress().getPort() + "/destination");
          exchange.sendResponseHeaders(307, -1);
          exchange.close();
        });
    server.createContext(
        "/destination",
        exchange -> {
          followed.incrementAndGet();
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });
    server.start();
    try {
      var client = new IsolatedKmsClient(config(server.getAddress().getPort()));
      TeaException failure =
          assertThrows(
              TeaException.class,
              () ->
                  client.getSecretValueWithOptions(
                      new GetSecretValueRequest().setSecretName("private-secret"),
                      new RuntimeOptions().setReadTimeout(2000)));
      assertEquals("RedirectRejected", failure.getCode());
      assertFalse(failure.toString().contains("private-"));
      assertEquals(0, followed.get());
    } finally {
      server.stop(0);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void nativeServiceFailuresAndMalformedResponsesNeverExposeResponseData() throws Exception {
    var transport = org.mockito.Mockito.mock(java.net.http.HttpClient.class);
    java.net.http.HttpResponse<byte[]> reply =
        org.mockito.Mockito.mock(java.net.http.HttpResponse.class);
    org.mockito.Mockito.when(
            transport.send(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.<java.net.http.HttpResponse.BodyHandler<byte[]>>any()))
        .thenReturn(reply);
    var client = new IsolatedKmsClient(config(1).setSecurityToken(null), transport);
    var request = new GetSecretValueRequest().setSecretName("private-secret");
    for (String body :
        new String[] {
          "{\"Code\":\"Forbidden\",\"Message\":\"private-secret\"}",
          "{\"Message\":\"private-secret\"}"
        }) {
      org.mockito.Mockito.when(reply.statusCode()).thenReturn(403);
      org.mockito.Mockito.when(reply.body()).thenReturn(body.getBytes(StandardCharsets.UTF_8));
      var failure =
          assertThrows(
              TeaException.class,
              () -> client.getSecretValueWithOptions(request, new RuntimeOptions()));
      assertFalse(failure.toString().contains("private-secret"));
      assertEquals(
          body.contains("Code") ? "Forbidden" : "CredentialServiceFailure", failure.getCode());
    }
    org.mockito.Mockito.when(reply.statusCode()).thenReturn(200);
    org.mockito.Mockito.when(reply.body()).thenReturn("malformed".getBytes(StandardCharsets.UTF_8));
    assertThrows(
        com.fasterxml.jackson.core.JsonProcessingException.class,
        () -> client.getSecretValueWithOptions(request, new RuntimeOptions()));
  }

  @Test
  void interruptedHttpCallsRetainCancellationAndDoNotRetry() throws Exception {
    var transport = org.mockito.Mockito.mock(java.net.http.HttpClient.class);
    org.mockito.Mockito.when(
            transport.send(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.<java.net.http.HttpResponse.BodyHandler<byte[]>>any()))
        .thenThrow(new InterruptedException("cancelled"));
    var client = new IsolatedKmsClient(config(1), transport);
    try {
      assertThrows(
          InterruptedException.class,
          () ->
              client.getSecretValueWithOptions(
                  new GetSecretValueRequest().setSecretName("secret"), new RuntimeOptions()));
      assertTrue(Thread.currentThread().isInterrupted());
      org.mockito.Mockito.verify(transport)
          .send(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void rejectsAmbiguousProxyConfigurationAndUnsupportedOperations() throws Exception {
    for (String proxy : new String[] {"http://user:password@proxy", "missing-host"}) {
      assertThrows(
          IllegalArgumentException.class,
          () -> new IsolatedKmsClient(config(1).setHttpProxy(proxy)));
    }
    var client = new IsolatedKmsClient(config(1));
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            client.doRPCRequest(
                "DeleteSecret", "version", "https", "POST", "AK", "json", null, null));
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            client.doRPCRequest(
                "GetSecretValue", "version", "https", "GET", "AK", "json", null, null));
  }
}

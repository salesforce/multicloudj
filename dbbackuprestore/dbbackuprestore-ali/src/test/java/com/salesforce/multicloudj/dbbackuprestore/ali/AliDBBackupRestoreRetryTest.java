package com.salesforce.multicloudj.dbbackuprestore.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.aliyun.hbr20170908.Client;
import com.aliyun.hbr20170908.models.DescribeOtsTableSnapshotsResponse;
import com.aliyun.tea.TeaException;
import com.aliyun.tea.TeaRetryableException;
import com.aliyun.tea.TeaUnretryableException;
import com.aliyun.teaopenapi.models.Config;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.dbbackuprestore.client.DBBackupRestoreClient;
import com.salesforce.multicloudj.dbbackuprestore.driver.RestoreRequest;
import com.salesforce.multicloudj.dbbackuprestore.driver.RestoreStatus;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class AliDBBackupRestoreRetryTest {
  private static final RetryConfig RETRY =
      RetryConfig.builder().maxAttempts(3).mode(RetryConfig.Mode.FIXED).fixedDelayMillis(1).build();
  private final AtomicInteger requests = new AtomicInteger();
  private HttpServer server;

  @AfterEach
  void stopServer() {
    if (server != null) {
      server.stop(0);
    }
  }

  private AliDBBackupRestore.Builder localHbr(int status, int failures, String success)
      throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          try (exchange) {
            exchange.getRequestBody().readAllBytes();
            boolean fail = requests.incrementAndGet() <= failures;
            String body = fail ? "{\"Code\":\"TestError\",\"Message\":\"failed\"}" : success;
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(fail ? status : 200, bytes.length);
            exchange.getResponseBody().write(bytes);
          }
        });
    server.start();
    return new AliDBBackupRestore.Builder() {
      @Override
      Config clientConfig() {
        return super.clientConfig()
            .setCredential(null)
            .setAccessKeyId("test-id")
            .setAccessKeySecret("test-secret")
            .setProtocol("http")
            .setEndpoint("127.0.0.1:" + server.getAddress().getPort())
            .setEnableUsageDataCollection(false);
      }
    }.withRegion("cn-shanghai").withResourceName("table").withRetryConfig(RETRY);
  }

  @Test
  void snapshotLookupRecoversAfterTransientFailures() throws Exception {
    var driver =
        localHbr(503, 2, "{\"Snapshots\":[{\"SnapshotId\":\"s-1\",\"Status\":\"COMPLETE\"}]}")
            .build();
    assertEquals("s-1", driver.getBackup("s-1").getBackupId());
    assertEquals(3, requests.get());
  }

  @Test
  void getBackupSharesTheListAttemptLimit() throws Exception {
    try (var client = new DBBackupRestoreClient(localHbr(503, 10, "{}").build())) {
      var failure = assertThrows(UnknownException.class, () -> client.getBackup("s-1"));
      assertEquals(503, assertInstanceOf(TeaException.class, failure.getCause()).getStatusCode());
      assertTrue(failure.isRetryable());
    }
    assertEquals(3, requests.get());
  }

  @Test
  void statusLookupRetriesThrottling() throws Exception {
    var driver =
        localHbr(429, 1, "{\"RestoreJobs\":{\"RestoreJob\":[{\"Status\":\"RUNNING\"}]}}").build();
    assertEquals(RestoreStatus.RESTORING, driver.getRestoreJob("r-1").getStatus());
    assertEquals(2, requests.get());
  }

  @Test
  void statusLookupMapsCheckedFailureWithOriginalCause() throws Exception {
    var hbr = mock(Client.class);
    var failure = new Exception("Failed to look up restore job");
    when(hbr.describeRestoreJobs2(any())).thenThrow(failure);
    var driver =
        new AliDBBackupRestore.Builder()
            .withRegion("cn-shanghai")
            .withResourceName("table")
            .withHbrClient(hbr)
            .build();

    var mapped = assertThrows(UnknownException.class, () -> driver.getRestoreJob("r-1"));
    assertSame(failure, mapped.getCause());
  }

  @Test
  void restoreSubmissionDoesNotRetryAfterServerError() throws Exception {
    var driver = localHbr(503, 1, "{\"RestoreId\":\"r-2\"}").build();
    var request = RestoreRequest.builder().backupId("s-1").vaultId("v-1").build();
    var failure = assertThrows(UnknownException.class, () -> driver.restoreBackup(request));
    assertEquals(503, assertInstanceOf(TeaException.class, failure.getCause()).getStatusCode());
    assertEquals(1, requests.get());
  }

  @Test
  void forbiddenIsNotRetried() throws Exception {
    var driver = localHbr(403, 1, "{}").build();
    var failure = assertThrows(UnknownException.class, driver::listBackups);
    assertEquals(403, assertInstanceOf(TeaException.class, failure.getCause()).getStatusCode());
    assertFalse(failure.isRetryable());
    assertEquals(1, requests.get());
  }

  @Test
  void publicBuilderRetriesWrappedTransportFailures() throws Exception {
    try (var clients = mockConstruction(Client.class);
        var client =
            DBBackupRestoreClient.builder("ali")
                .withRegion("cn-shanghai")
                .withResourceName("table")
                .withRetryConfig(RETRY)
                .build()) {
      Client hbr = clients.constructed().get(0);
      when(hbr.describeOtsTableSnapshots(any()))
          .thenThrow(new TeaUnretryableException(new TeaRetryableException()))
          .thenReturn(new DescribeOtsTableSnapshotsResponse());
      assertTrue(client.listBackups().isEmpty());
      verify(hbr, times(2)).describeOtsTableSnapshots(any());
    }
  }

  @Test
  void rebuildingWithNoRetryConfigLeavesTheFirstClientConfigured() throws Exception {
    var builder = localHbr(503, 10, "{}");
    var configured = builder.build();
    var unconfigured = builder.withRetryConfig(null).build();
    assertThrows(UnknownException.class, unconfigured::listBackups);
    assertEquals(1, requests.get());
    assertThrows(UnknownException.class, configured::listBackups);
    assertEquals(4, requests.get());
  }

  @Test
  void injectedClientKeepsItsOwnRetryPolicy() throws Exception {
    Client injected = mock(Client.class);
    var failure = new TeaUnretryableException(new TeaRetryableException());
    when(injected.describeOtsTableSnapshots(any())).thenThrow(failure);
    var driver =
        new AliDBBackupRestore.Builder()
            .withRegion("cn-shanghai")
            .withResourceName("table")
            .withRetryConfig(RETRY)
            .withHbrClient(injected)
            .build();
    var mapped = assertThrows(UnknownException.class, driver::listBackups);
    assertSame(failure, mapped.getCause());
    assertTrue(mapped.isRetryable());
    verify(injected).describeOtsTableSnapshots(any());
  }

  @Test
  void managedClientUsesDefaultCredentialsAndCapsBothTimeouts() {
    var builder = new AliDBBackupRestore.Builder().withRegion("cn-shanghai");
    Config defaults = builder.clientConfig();
    assertNotNull(defaults.getCredential());
    assertNull(defaults.getConnectTimeout());
    assertNull(defaults.getReadTimeout());

    Config bounded =
        builder
            .withRetryConfig(RetryConfig.builder().attemptTimeout(500L).totalTimeout(300L).build())
            .clientConfig();
    assertEquals(300, bounded.getConnectTimeout());
    assertEquals(300, bounded.getReadTimeout());
    Config large =
        builder
            .withRetryConfig(RetryConfig.builder().attemptTimeout(Long.MAX_VALUE).build())
            .clientConfig();
    assertEquals(Integer.MAX_VALUE, large.getReadTimeout());
  }
}

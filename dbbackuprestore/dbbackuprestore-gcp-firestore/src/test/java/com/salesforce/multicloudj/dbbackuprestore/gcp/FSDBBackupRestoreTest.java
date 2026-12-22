package com.salesforce.multicloudj.dbbackuprestore.gcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.gax.longrunning.OperationFuture;
import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.rpc.ApiCallContext;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.api.gax.rpc.UnaryCallable;
import com.google.cloud.firestore.v1.FirestoreAdminClient;
import com.google.cloud.firestore.v1.FirestoreAdminSettings;
import com.google.firestore.admin.v1.Backup;
import com.google.firestore.admin.v1.Database;
import com.google.firestore.admin.v1.ListBackupsResponse;
import com.google.firestore.admin.v1.RestoreDatabaseMetadata;
import com.google.firestore.admin.v1.RestoreDatabaseRequest;
import com.google.longrunning.GetOperationRequest;
import com.google.longrunning.Operation;
import com.google.longrunning.OperationsClient;
import com.google.protobuf.Any;
import com.google.protobuf.Timestamp;
import com.google.rpc.Status;
import com.salesforce.multicloudj.common.exceptions.ResourceAlreadyExistsException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.dbbackuprestore.driver.BackupStatus;
import com.salesforce.multicloudj.dbbackuprestore.driver.Restore;
import com.salesforce.multicloudj.dbbackuprestore.driver.RestoreRequest;
import com.salesforce.multicloudj.dbbackuprestore.driver.RestoreStatus;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;

/** Unit tests for FSDBBackupRestore. */
@ExtendWith(MockitoExtension.class)
public class FSDBBackupRestoreTest {

  @Mock private FirestoreAdminClient mockFirestoreClient;

  @Mock private OperationsClient mockOperationsClient;
  @Mock private UnaryCallable<GetOperationRequest, Operation> getOperation;

  private FSDBBackupRestore dbBackupRestore;
  private static final String DATABASE_ID = "(default)";
  private static final String LOCATION = "us-central1";

  @BeforeEach
  void setUp() {
    dbBackupRestore =
        new FSDBBackupRestore.Builder()
            .withFirestoreAdminClient(mockFirestoreClient)
            .withRegion(LOCATION)
            .withResourceName(DATABASE_ID)
            .build();
  }

  @Test
  void testListBackups() {
    Backup backup1 =
        Backup.newBuilder()
            .setName("projects/my-project/locations/us-central1/backups/backup-1")
            .setDatabase("projects/my-project/databases/(default)")
            .setState(Backup.State.READY)
            .setSnapshotTime(
                Timestamp.newBuilder().setSeconds(Instant.now().getEpochSecond()).build())
            .setExpireTime(
                Timestamp.newBuilder()
                    .setSeconds(Instant.now().plusSeconds(86400).getEpochSecond())
                    .build())
            .build();

    Backup backup2 =
        Backup.newBuilder()
            .setName("projects/my-project/locations/us-central1/backups/backup-2")
            .setDatabase("projects/my-project/databases/(default)")
            .setState(Backup.State.CREATING)
            .setSnapshotTime(
                Timestamp.newBuilder().setSeconds(Instant.now().getEpochSecond()).build())
            .setExpireTime(
                Timestamp.newBuilder()
                    .setSeconds(Instant.now().plusSeconds(86400).getEpochSecond())
                    .build())
            .build();

    ListBackupsResponse response =
        ListBackupsResponse.newBuilder().addAllBackups(Arrays.asList(backup1, backup2)).build();

    when(mockFirestoreClient.listBackups(LOCATION)).thenReturn(response);

    List<com.salesforce.multicloudj.dbbackuprestore.driver.Backup> backups =
        dbBackupRestore.listBackups();

    assertEquals(2, backups.size());
    assertEquals(BackupStatus.AVAILABLE, backups.get(0).getStatus());
    assertEquals(BackupStatus.CREATING, backups.get(1).getStatus());
    // Firestore Admin listBackups omits the stats sub-message, so size must be reported as
    // unavailable (-1), not a misleading 0. This is the path the client's FirestoreBackupStep uses.
    assertEquals(-1L, backups.get(0).getSizeInBytes());
    assertEquals(-1L, backups.get(1).getSizeInBytes());
    assertNull(backups.get(0).getVaultId()); // GCP doesn't use vaults
    verify(mockFirestoreClient, times(1)).listBackups(LOCATION);
  }

  @Test
  void testGetBackup() {
    Instant snapshotTime = Instant.now();
    Instant expireTime = snapshotTime.plusSeconds(86400);

    Backup backup =
        Backup.newBuilder()
            .setName("projects/my-project/locations/us-central1/backups/backup-123")
            .setDatabase("projects/my-project/databases/(default)")
            .setState(Backup.State.READY)
            .setSnapshotTime(
                Timestamp.newBuilder()
                    .setSeconds(snapshotTime.getEpochSecond())
                    .setNanos(snapshotTime.getNano())
                    .build())
            .setExpireTime(
                Timestamp.newBuilder()
                    .setSeconds(expireTime.getEpochSecond())
                    .setNanos(expireTime.getNano())
                    .build())
            .setStats(Backup.Stats.newBuilder().setSizeBytes(2048).build())
            .build();

    when(mockFirestoreClient.getBackup(
            "projects/my-project/locations/us-central1/backups/backup-123"))
        .thenReturn(backup);

    com.salesforce.multicloudj.dbbackuprestore.driver.Backup result =
        dbBackupRestore.getBackup("projects/my-project/locations/us-central1/backups/backup-123");

    assertNotNull(result);
    assertEquals(
        "projects/my-project/locations/us-central1/backups/backup-123", result.getBackupId());
    assertEquals(BackupStatus.AVAILABLE, result.getStatus());
    assertEquals(2048L, result.getSizeInBytes());
    assertNull(result.getVaultId());
    verify(mockFirestoreClient, times(1))
        .getBackup("projects/my-project/locations/us-central1/backups/backup-123");
  }

  @Test
  void testGetBackup_NoStats_ReturnsMinusOne() {
    // Firestore Admin often omits the stats sub-message (e.g. on the REST/HTTP-JSON transport, and
    // for backups whose stats have not materialized). Absent stats must map to -1 (unavailable),
    // not the protobuf default 0 that would otherwise leak through getStats().getSizeBytes().
    Backup backup =
        Backup.newBuilder()
            .setName("projects/my-project/locations/us-central1/backups/backup-nostats")
            .setDatabase("projects/my-project/databases/(default)")
            .setState(Backup.State.READY)
            .setSnapshotTime(
                Timestamp.newBuilder().setSeconds(Instant.now().getEpochSecond()).build())
            .setExpireTime(
                Timestamp.newBuilder()
                    .setSeconds(Instant.now().plusSeconds(86400).getEpochSecond())
                    .build())
            .build();

    when(mockFirestoreClient.getBackup(
            "projects/my-project/locations/us-central1/backups/backup-nostats"))
        .thenReturn(backup);

    com.salesforce.multicloudj.dbbackuprestore.driver.Backup result =
        dbBackupRestore.getBackup(
            "projects/my-project/locations/us-central1/backups/backup-nostats");

    assertNotNull(result);
    assertEquals(BackupStatus.AVAILABLE, result.getStatus());
    assertEquals(-1L, result.getSizeInBytes());
  }

  @Test
  void testGetBackup_StatsPresentWithZeroSize_ReturnsZero() {
    // A genuinely empty backup (stats present, size 0) must report 0, not -1. hasStats() lets us
    // distinguish "field absent" (unavailable) from "present with a real zero".
    Backup backup =
        Backup.newBuilder()
            .setName("projects/my-project/locations/us-central1/backups/backup-empty")
            .setDatabase("projects/my-project/databases/(default)")
            .setState(Backup.State.READY)
            .setSnapshotTime(
                Timestamp.newBuilder().setSeconds(Instant.now().getEpochSecond()).build())
            .setExpireTime(
                Timestamp.newBuilder()
                    .setSeconds(Instant.now().plusSeconds(86400).getEpochSecond())
                    .build())
            .setStats(Backup.Stats.newBuilder().setSizeBytes(0).build())
            .build();

    when(mockFirestoreClient.getBackup(
            "projects/my-project/locations/us-central1/backups/backup-empty"))
        .thenReturn(backup);

    com.salesforce.multicloudj.dbbackuprestore.driver.Backup result =
        dbBackupRestore.getBackup(
            "projects/my-project/locations/us-central1/backups/backup-empty");

    assertNotNull(result);
    assertEquals(0L, result.getSizeInBytes());
  }

  @Test
  void testRestoreBackup() throws Exception {
    RestoreRequest request =
        RestoreRequest.builder()
            .backupId("projects/my-project/locations/us-central1/backups/backup-789")
            .targetResource("restored-db")
            .build();

    // Mock OperationFuture
    @SuppressWarnings("unchecked")
    OperationFuture<Database, RestoreDatabaseMetadata> mockOperationFuture =
        org.mockito.Mockito.mock(OperationFuture.class);
    when(mockOperationFuture.getName()).thenReturn("operations/restore-job-123");

    when(mockFirestoreClient.restoreDatabaseAsync(any(RestoreDatabaseRequest.class)))
        .thenReturn(mockOperationFuture);

    String restoreId = dbBackupRestore.restoreBackup(request);

    assertNotNull(restoreId);
    assertEquals("operations/restore-job-123", restoreId);

    ArgumentCaptor<RestoreDatabaseRequest> captor =
        ArgumentCaptor.forClass(RestoreDatabaseRequest.class);
    verify(mockFirestoreClient, times(1)).restoreDatabaseAsync(captor.capture());

    RestoreDatabaseRequest capturedRequest = captor.getValue();
    assertEquals(
        "projects/my-project/locations/us-central1/backups/backup-789",
        capturedRequest.getBackup());
    assertEquals("restored-db", capturedRequest.getDatabaseId());
    assertEquals("projects/my-project", capturedRequest.getParent());
  }

  @Test
  void testRestoreBackup_WithCmekEncryption() throws Exception {
    String kmsKeyName =
        "projects/my-project/locations/us-central1/keyRings/my-ring/cryptoKeys/my-key";
    RestoreRequest request =
        RestoreRequest.builder()
            .backupId("projects/my-project/locations/us-central1/backups/backup-789")
            .targetResource("restored-db")
            .kmsEncryptionKeyId(kmsKeyName)
            .build();

    @SuppressWarnings("unchecked")
    OperationFuture<Database, RestoreDatabaseMetadata> mockOperationFuture =
        org.mockito.Mockito.mock(OperationFuture.class);
    when(mockOperationFuture.getName()).thenReturn("operations/restore-job-456");

    when(mockFirestoreClient.restoreDatabaseAsync(any(RestoreDatabaseRequest.class)))
        .thenReturn(mockOperationFuture);

    String restoreId = dbBackupRestore.restoreBackup(request);

    assertEquals("operations/restore-job-456", restoreId);

    ArgumentCaptor<RestoreDatabaseRequest> captor =
        ArgumentCaptor.forClass(RestoreDatabaseRequest.class);
    verify(mockFirestoreClient, times(1)).restoreDatabaseAsync(captor.capture());

    RestoreDatabaseRequest capturedRequest = captor.getValue();
    assertTrue(capturedRequest.hasEncryptionConfig());
    assertEquals(
        kmsKeyName,
        capturedRequest.getEncryptionConfig().getCustomerManagedEncryption().getKmsKeyName());
  }

  private Restore setupGetRestoreJobTest(
      String restoreId, boolean isDone, boolean hasError, boolean includeEndTime) {
    Instant startTime = Instant.now().minusSeconds(300);
    Instant endTime = Instant.now();

    RestoreDatabaseMetadata.Builder metadataBuilder =
        RestoreDatabaseMetadata.newBuilder()
            .setBackup("projects/my-project/locations/us-central1/backups/backup-789")
            .setDatabase("projects/my-project/databases/restored-db")
            .setStartTime(
                Timestamp.newBuilder()
                    .setSeconds(startTime.getEpochSecond())
                    .setNanos(startTime.getNano())
                    .build());

    if (includeEndTime) {
      metadataBuilder.setEndTime(
          Timestamp.newBuilder()
              .setSeconds(endTime.getEpochSecond())
              .setNanos(endTime.getNano())
              .build());
    }

    Operation.Builder operationBuilder =
        Operation.newBuilder()
            .setName(restoreId)
            .setDone(isDone)
            .setMetadata(Any.pack(metadataBuilder.build()));

    if (hasError) {
      operationBuilder.setError(
          Status.newBuilder().setCode(13).setMessage("Restore operation failed").build());
    }

    when(mockFirestoreClient.getOperationsClient()).thenReturn(mockOperationsClient);
    when(mockOperationsClient.getOperationCallable()).thenReturn(getOperation);
    GetOperationRequest request = GetOperationRequest.newBuilder().setName(restoreId).build();
    when(getOperation.call(request, null)).thenReturn(operationBuilder.build());

    Restore restore = dbBackupRestore.getRestoreJob(restoreId);

    assertNotNull(restore);
    assertEquals(restoreId, restore.getRestoreId());
    assertEquals(
        "projects/my-project/locations/us-central1/backups/backup-789", restore.getBackupId());
    assertEquals("projects/my-project/databases/restored-db", restore.getTargetResource());
    verify(mockFirestoreClient, times(1)).getOperationsClient();
    verify(getOperation).call(request, null);

    return restore;
  }

  @Test
  void testGetRestore_Job_Restoring() {
    String restoreId = "projects/my-project/locations/us-central1/operations/operation-123";
    Restore restore = setupGetRestoreJobTest(restoreId, false, false, false);

    assertEquals(RestoreStatus.RESTORING, restore.getStatus());
    assertNotNull(restore.getStartTime());
    assertNull(restore.getEndTime());
  }

  @Test
  void testGetRestore_Job_Completed() {
    String restoreId = "projects/my-project/locations/us-central1/operations/operation-456";
    Restore restore = setupGetRestoreJobTest(restoreId, true, false, true);

    assertEquals(RestoreStatus.COMPLETED, restore.getStatus());
    assertNotNull(restore.getStartTime());
    assertNotNull(restore.getEndTime());
  }

  @Test
  void testGetRestore_Job_Failed() {
    String restoreId = "projects/my-project/locations/us-central1/operations/operation-789";
    Restore restore = setupGetRestoreJobTest(restoreId, true, true, false);

    assertEquals(RestoreStatus.FAILED, restore.getStatus());
    assertNotNull(restore.getStartTime());
  }

  @Test
  void testMapException() {
    assertInstanceOf(
        UnknownException.class,
        dbBackupRestore.mapException(new RuntimeException("Generic error")));

    ApiException apiException = org.mockito.Mockito.mock(ApiException.class);
    StatusCode mockStatusCode = org.mockito.Mockito.mock(StatusCode.class);
    when(apiException.getStatusCode()).thenReturn(mockStatusCode);
    when(mockStatusCode.getCode()).thenReturn(StatusCode.Code.NOT_FOUND);
    assertInstanceOf(
        ResourceNotFoundException.class, dbBackupRestore.mapException(apiException));

    when(mockStatusCode.getCode()).thenReturn(StatusCode.Code.ALREADY_EXISTS);
    assertInstanceOf(
        ResourceAlreadyExistsException.class, dbBackupRestore.mapException(apiException));

    when(mockStatusCode.getCode()).thenReturn(StatusCode.Code.PERMISSION_DENIED);
    assertInstanceOf(
        UnAuthorizedException.class, dbBackupRestore.mapException(apiException));

    when(mockStatusCode.getCode()).thenReturn(StatusCode.Code.UNAUTHENTICATED);
    assertInstanceOf(
        UnAuthorizedException.class, dbBackupRestore.mapException(apiException));

    when(mockStatusCode.getCode()).thenReturn(StatusCode.Code.INTERNAL);
    assertInstanceOf(
        UnknownException.class, dbBackupRestore.mapException(apiException));

    when(mockStatusCode.getCode()).thenReturn(StatusCode.Code.INVALID_ARGUMENT);
    assertInstanceOf(
        UnknownException.class, dbBackupRestore.mapException(apiException));
  }

  @Test
  void testBuilder() {
    FSDBBackupRestore.Builder builder = new FSDBBackupRestore.Builder();
    assertNotNull(builder);

    // Test that building with all required fields creates an instance
    FSDBBackupRestore instance =
        builder
            .withFirestoreAdminClient(mockFirestoreClient)
            .withRetryConfig(fixedRetryConfig())
            .withRegion(LOCATION)
            .withResourceName(DATABASE_ID)
            .build();

    assertNotNull(instance);
    assertEquals("gcp-firestore", instance.getProviderId());
    when(mockFirestoreClient.getOperationsClient()).thenReturn(mockOperationsClient);
    when(mockOperationsClient.getOperationCallable()).thenReturn(getOperation);
    when(getOperation.call(GetOperationRequest.newBuilder().setName("op").build(), null))
        .thenReturn(Operation.newBuilder().setName("op").build());
    assertEquals("op", instance.getRestoreJob("op").getRestoreId());
  }

  @Test
  void testDefaultConstructor() {
    FSDBBackupRestore defaultInstance = new FSDBBackupRestore();
    assertNotNull(defaultInstance);
    assertEquals("gcp-firestore", defaultInstance.getProviderId());

    FSDBBackupRestore.Builder builder = defaultInstance.builder();
    Assertions.assertNotNull(builder);
  }

  @Test
  void testClose() {
    doNothing().when(mockFirestoreClient).close();
    dbBackupRestore.close();
    verify(mockFirestoreClient, times(1)).close();
  }

  @Test
  void testRetryConfigPreservesSingleAttemptAndAppliesTimeout() throws IOException {
    FirestoreAdminSettings settings = buildFirestoreAdminSettings(fixedRetryConfig());

    for (var call :
        List.of(
            settings.listBackupsSettings(),
            settings.getBackupSettings(),
            settings.restoreDatabaseOperationSettings().getInitialCallSettings())) {
      assertTrue(call.getRetryableCodes().isEmpty());
      assertEquals(Duration.ofSeconds(2), call.getRetrySettings().getTotalTimeoutDuration());
    }
  }

  @Test
  void testTotalTimeoutAlonePreservesShorterRestoreDeadline() throws IOException {
    var defaults = FirestoreAdminSettings.newBuilder().restoreDatabaseOperationSettings();
    var timeout = defaults.getInitialCallSettings().getRetrySettings().getTotalTimeoutDuration();
    var config = RetryConfig.builder().totalTimeout(timeout.toMillis() * 2).build();
    var settings = buildFirestoreAdminSettings(config);

    var initial = settings.restoreDatabaseOperationSettings().getInitialCallSettings();
    assertEquals(timeout, initial.getRetrySettings().getTotalTimeoutDuration());
    assertEquals(
        timeout.multipliedBy(2),
        settings.getBackupSettings().getRetrySettings().getTotalTimeoutDuration());
  }

  @Test
  void testSingleAttemptRespectsShorterTotalTimeout() throws IOException {
    FirestoreAdminSettings settings =
        buildFirestoreAdminSettings(
            RetryConfig.builder().maxAttempts(1).attemptTimeout(5000L).totalTimeout(700L).build());

    var initial = settings.restoreDatabaseOperationSettings().getInitialCallSettings();
    assertEquals(Duration.ofMillis(700), initial.getRetrySettings().getTotalTimeoutDuration());
    assertEquals(1, settings.getBackupSettings().getRetrySettings().getMaxAttempts());
    assertEquals(
        Duration.ofMillis(700),
        settings.getBackupSettings().getRetrySettings().getTotalTimeoutDuration());
  }

  @Test
  void testConfigWithoutTimeoutKeepsSingleAttemptDefaults() throws IOException {
    FirestoreAdminSettings defaults = FirestoreAdminSettings.newBuilder().build();
    for (RetryConfig config :
        List.of(
            RetryConfig.builder().build(),
            RetryConfig.builder().maxAttempts(3).build(),
            RetryConfig.builder().mode(RetryConfig.Mode.FIXED).fixedDelayMillis(100).build())) {
      var settings = buildFirestoreAdminSettings(config);
      assertTrue(settings.listBackupsSettings().getRetryableCodes().isEmpty());
      assertTrue(settings.getBackupSettings().getRetryableCodes().isEmpty());
      assertEquals(
          defaults.listBackupsSettings().getRetrySettings(),
          settings.listBackupsSettings().getRetrySettings());
      assertEquals(
          defaults.getBackupSettings().getRetrySettings(),
          settings.getBackupSettings().getRetrySettings());
      var initial = settings.restoreDatabaseOperationSettings().getInitialCallSettings();
      assertTrue(initial.getRetryableCodes().isEmpty());
      assertEquals(
          defaults.restoreDatabaseOperationSettings().getInitialCallSettings().getRetrySettings(),
          initial.getRetrySettings());
    }
  }

  @Test
  void testTimeoutOnlyDoesNotEnableBackupRetries() throws IOException {
    for (RetryConfig config :
        List.of(
            RetryConfig.builder().attemptTimeout(2000L).build(),
            RetryConfig.builder().totalTimeout(2000L).build())) {
      FirestoreAdminSettings settings = buildFirestoreAdminSettings(config);
      assertTrue(settings.listBackupsSettings().getRetryableCodes().isEmpty());
      assertTrue(settings.getBackupSettings().getRetryableCodes().isEmpty());
      assertEquals(
          Duration.ofSeconds(2),
          settings.listBackupsSettings().getRetrySettings().getTotalTimeoutDuration());
    }
  }

  @Test
  void testBuildPassesRetryConfigToAdminAndOperationsClients() throws IOException {
    try (MockedStatic<FirestoreAdminClient> mockedClient =
        mockStatic(FirestoreAdminClient.class)) {
      mockedClient
          .when(() -> FirestoreAdminClient.create(any(FirestoreAdminSettings.class)))
          .thenReturn(mockFirestoreClient);

      FSDBBackupRestore.Builder builder =
          new FSDBBackupRestore.Builder().withRegion(LOCATION).withResourceName(DATABASE_ID);
      FSDBBackupRestore driver = builder.withRetryConfig(fixedRetryConfig()).build();

      GetOperationRequest request = GetOperationRequest.newBuilder().setName("op").build();
      when(mockFirestoreClient.getOperationsClient()).thenReturn(mockOperationsClient);
      when(mockOperationsClient.getOperationCallable()).thenReturn(getOperation);
      when(getOperation.call(eq(request), any(ApiCallContext.class)))
          .thenReturn(Operation.newBuilder().setName("op").build());
      assertEquals("op", driver.getRestoreJob("op").getRestoreId());
      ArgumentCaptor<ApiCallContext> context = ArgumentCaptor.forClass(ApiCallContext.class);
      verify(getOperation).call(eq(request), context.capture());
      RetrySettings retries = context.getValue().getRetrySettings();
      assertEquals(4, retries.getMaxAttempts());
      assertEquals(Duration.ofMillis(100), retries.getInitialRetryDelayDuration());
      assertEquals(Duration.ofSeconds(2), retries.getInitialRpcTimeoutDuration());
      assertEquals(Duration.ofSeconds(10), retries.getTotalTimeoutDuration());

      builder.withRetryConfig(null).build();
      ArgumentCaptor<FirestoreAdminSettings> settings =
          ArgumentCaptor.forClass(FirestoreAdminSettings.class);
      mockedClient.verify(() -> FirestoreAdminClient.create(settings.capture()), times(2));
      var configured = settings.getAllValues().get(0).getBackupSettings().getRetrySettings();
      assertEquals(Duration.ofSeconds(2), configured.getTotalTimeoutDuration());
      assertEquals(
          FirestoreAdminSettings.newBuilder().getBackupSettings().getRetrySettings(),
          settings.getValue().getBackupSettings().getRetrySettings());
    }
  }

  private static FirestoreAdminSettings buildFirestoreAdminSettings(RetryConfig config)
      throws IOException {
    var settings = FirestoreAdminSettings.newBuilder();
    FSDBBackupRestore.Builder.applyRetryConfig(settings, config);
    return settings.build();
  }

  private static RetryConfig fixedRetryConfig() {
    return RetryConfig.builder()
        .mode(RetryConfig.Mode.FIXED)
        .maxAttempts(4)
        .fixedDelayMillis(100)
        .attemptTimeout(2000L)
        .totalTimeout(10000L)
        .build();
  }
}

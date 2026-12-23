package com.salesforce.multicloudj.dbbackuprestore.aws;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.dbbackuprestore.driver.Backup;
import com.salesforce.multicloudj.dbbackuprestore.driver.BackupStatus;
import com.salesforce.multicloudj.dbbackuprestore.driver.Restore;
import com.salesforce.multicloudj.dbbackuprestore.driver.RestoreRequest;
import com.salesforce.multicloudj.dbbackuprestore.driver.RestoreStatus;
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
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.services.backup.BackupClient;
import software.amazon.awssdk.services.backup.model.CalculatedLifecycle;
import software.amazon.awssdk.services.backup.model.DescribeRecoveryPointRequest;
import software.amazon.awssdk.services.backup.model.DescribeRecoveryPointResponse;
import software.amazon.awssdk.services.backup.model.DescribeRestoreJobRequest;
import software.amazon.awssdk.services.backup.model.DescribeRestoreJobResponse;
import software.amazon.awssdk.services.backup.model.ListRecoveryPointsByResourceRequest;
import software.amazon.awssdk.services.backup.model.ListRecoveryPointsByResourceResponse;
import software.amazon.awssdk.services.backup.model.RecoveryPointByResource;
import software.amazon.awssdk.services.backup.model.RecoveryPointStatus;
import software.amazon.awssdk.services.backup.model.RestoreJobStatus;
import software.amazon.awssdk.services.backup.model.StartRestoreJobRequest;
import software.amazon.awssdk.services.backup.model.StartRestoreJobResponse;

/** Unit tests for AwsDBBackupRestore. */
@ExtendWith(MockitoExtension.class)
public class AwsDBBackupRestoreTest {

  @Mock private BackupClient mockBackupClient;

  private AwsDBBackupRestore dbBackupRestore;
  private static final String TABLE_ARN =
      "arn:aws:dynamodb:us-west-2:123456789012:table/test-table";
  private static final String IAM_ROLE_ARN = "arn:aws:iam::123456789012:role/RestoreRole";

  @BeforeEach
  void setUp() {
    dbBackupRestore =
        new AwsDBBackupRestore.Builder()
            .withBackupClient(mockBackupClient)
            .withRegion("us-west-2")
            .withResourceName(TABLE_ARN)
            .build();
  }

  @Test
  void testListBackups() {
    RecoveryPointByResource recovery1 =
        RecoveryPointByResource.builder()
            .recoveryPointArn("arn:aws:backup:us-west-2:123456789012:recovery-point:1")
            .backupVaultName("Default")
            .status(RecoveryPointStatus.COMPLETED)
            .creationDate(Instant.now())
            .backupSizeBytes(1024L)
            .build();

    RecoveryPointByResource recovery2 =
        RecoveryPointByResource.builder()
            .recoveryPointArn("arn:aws:backup:us-west-2:123456789012:recovery-point:2")
            .backupVaultName("Default")
            .status(RecoveryPointStatus.CREATING)
            .creationDate(Instant.now())
            .backupSizeBytes(2048L)
            .build();

    ListRecoveryPointsByResourceResponse response =
        ListRecoveryPointsByResourceResponse.builder()
            .recoveryPoints(Arrays.asList(recovery1, recovery2))
            .build();

    when(mockBackupClient.listRecoveryPointsByResource(
            any(ListRecoveryPointsByResourceRequest.class)))
        .thenReturn(response);

    List<Backup> backups = dbBackupRestore.listBackups();

    assertEquals(2, backups.size());
    assertEquals(BackupStatus.AVAILABLE, backups.get(0).getStatus());
    assertEquals(BackupStatus.CREATING, backups.get(1).getStatus());
    assertEquals(1024L, backups.get(0).getSizeInBytes());
    assertEquals(2048L, backups.get(1).getSizeInBytes());
    assertEquals("Default", backups.get(0).getVaultId());
    verify(mockBackupClient, times(1))
        .listRecoveryPointsByResource(any(ListRecoveryPointsByResourceRequest.class));
  }

  @Test
  void testListBackups_NullSize_ReturnsMinusOne() {
    // AWS returns a boxed Long for backupSizeBytes(); it is null when the size has not been
    // computed yet (e.g. a recovery point still in CREATING/PARTIAL). Unboxing null into the
    // model's primitive long would throw NPE, so an absent size must map to -1 (unavailable)
    // per the Backup.sizeInBytes contract.
    RecoveryPointByResource recoveryNoSize =
        RecoveryPointByResource.builder()
            .recoveryPointArn("arn:aws:backup:us-west-2:123456789012:recovery-point:nosize")
            .backupVaultName("Default")
            .status(RecoveryPointStatus.CREATING)
            .creationDate(Instant.now())
            .build();

    ListRecoveryPointsByResourceResponse response =
        ListRecoveryPointsByResourceResponse.builder()
            .recoveryPoints(Arrays.asList(recoveryNoSize))
            .build();

    when(mockBackupClient.listRecoveryPointsByResource(
            any(ListRecoveryPointsByResourceRequest.class)))
        .thenReturn(response);

    List<Backup> backups = dbBackupRestore.listBackups();

    assertEquals(1, backups.size());
    assertEquals(-1L, backups.get(0).getSizeInBytes());
  }

  @Test
  void testGetBackup() {
    Instant creationTime = Instant.now();
    Instant expiryTime = creationTime.plusSeconds(86400);

    // Mock listRecoveryPointsByResource to find the vault
    RecoveryPointByResource recovery =
        RecoveryPointByResource.builder()
            .recoveryPointArn("arn:aws:backup:us-west-2:123456789012:recovery-point:123")
            .backupVaultName("MyVault")
            .backupSizeBytes(1024L)
            .build();

    ListRecoveryPointsByResourceResponse listResponse =
        ListRecoveryPointsByResourceResponse.builder()
            .recoveryPoints(Arrays.asList(recovery))
            .build();

    when(mockBackupClient.listRecoveryPointsByResource(
            any(ListRecoveryPointsByResourceRequest.class)))
        .thenReturn(listResponse);

    DescribeRecoveryPointResponse response =
        DescribeRecoveryPointResponse.builder()
            .recoveryPointArn("arn:aws:backup:us-west-2:123456789012:recovery-point:123")
            .backupVaultName("MyVault")
            .status(RecoveryPointStatus.COMPLETED)
            .creationDate(creationTime)
            .calculatedLifecycle(CalculatedLifecycle.builder().deleteAt(expiryTime).build())
            .backupSizeInBytes(2048L)
            .build();

    when(mockBackupClient.describeRecoveryPoint(any(DescribeRecoveryPointRequest.class)))
        .thenReturn(response);

    Backup backup =
        dbBackupRestore.getBackup("arn:aws:backup:us-west-2:123456789012:recovery-point:123");

    assertNotNull(backup);
    assertEquals("arn:aws:backup:us-west-2:123456789012:recovery-point:123", backup.getBackupId());
    assertEquals(BackupStatus.AVAILABLE, backup.getStatus());
    assertEquals(creationTime, backup.getCreationTime());
    assertEquals(expiryTime, backup.getExpiryTime());
    assertEquals(2048L, backup.getSizeInBytes());
    assertEquals("MyVault", backup.getVaultId());
    verify(mockBackupClient, times(1))
        .describeRecoveryPoint(any(DescribeRecoveryPointRequest.class));
  }

  @Test
  void testGetBackup_NullSize_ReturnsMinusOne() {
    // DescribeRecoveryPoint returns a boxed Long for backupSizeInBytes(); when AWS omits it (size
    // not yet computed) the unguarded mapper would unbox null and throw NPE. It must instead map to
    // -1 (unavailable), consistent with the Backup.sizeInBytes contract and the other substrates.
    RecoveryPointByResource recovery =
        RecoveryPointByResource.builder()
            .recoveryPointArn("arn:aws:backup:us-west-2:123456789012:recovery-point:nosize")
            .backupVaultName("MyVault")
            .build();

    ListRecoveryPointsByResourceResponse listResponse =
        ListRecoveryPointsByResourceResponse.builder()
            .recoveryPoints(Arrays.asList(recovery))
            .build();

    when(mockBackupClient.listRecoveryPointsByResource(
            any(ListRecoveryPointsByResourceRequest.class)))
        .thenReturn(listResponse);

    DescribeRecoveryPointResponse response =
        DescribeRecoveryPointResponse.builder()
            .recoveryPointArn("arn:aws:backup:us-west-2:123456789012:recovery-point:nosize")
            .backupVaultName("MyVault")
            .status(RecoveryPointStatus.CREATING)
            .creationDate(Instant.now())
            .build();

    when(mockBackupClient.describeRecoveryPoint(any(DescribeRecoveryPointRequest.class)))
        .thenReturn(response);

    Backup backup =
        dbBackupRestore.getBackup("arn:aws:backup:us-west-2:123456789012:recovery-point:nosize");

    assertNotNull(backup);
    assertEquals(-1L, backup.getSizeInBytes());
  }

  @Test
  void testRestoreBackup() {
    RestoreRequest request =
        RestoreRequest.builder()
            .backupId("arn:aws:backup:us-west-2:123456789012:recovery-point:789")
            .targetResource("restored-table")
            .roleId(IAM_ROLE_ARN)
            .build();

    StartRestoreJobResponse response =
        StartRestoreJobResponse.builder().restoreJobId("restore-job-123").build();

    when(mockBackupClient.startRestoreJob(any(StartRestoreJobRequest.class))).thenReturn(response);

    dbBackupRestore.restoreBackup(request);

    ArgumentCaptor<StartRestoreJobRequest> captor =
        ArgumentCaptor.forClass(StartRestoreJobRequest.class);
    verify(mockBackupClient, times(1)).startRestoreJob(captor.capture());

    StartRestoreJobRequest capturedRequest = captor.getValue();
    assertEquals(
        "arn:aws:backup:us-west-2:123456789012:recovery-point:789",
        capturedRequest.recoveryPointArn());
    assertEquals(IAM_ROLE_ARN, capturedRequest.iamRoleArn());
    assertEquals("DynamoDB", capturedRequest.resourceType());
    assertTrue(capturedRequest.metadata().containsKey("targetTableName"));
    assertEquals("restored-table", capturedRequest.metadata().get("targetTableName"));
    Assertions.assertFalse(capturedRequest.metadata().containsKey("encryptionType"));
    Assertions.assertFalse(capturedRequest.metadata().containsKey("kmsMasterKeyArn"));
  }

  @Test
  void testRestoreBackupWithKmsEncryption() {
    String kmsKeyArn = "arn:aws:kms:us-west-2:123456789012:key/abc-def-123";
    RestoreRequest request =
        RestoreRequest.builder()
            .backupId("arn:aws:backup:us-west-2:123456789012:recovery-point:789")
            .targetResource("restored-table")
            .roleId(IAM_ROLE_ARN)
            .kmsEncryptionKeyId(kmsKeyArn)
            .build();

    StartRestoreJobResponse response =
        StartRestoreJobResponse.builder().restoreJobId("restore-job-456").build();

    when(mockBackupClient.startRestoreJob(any(StartRestoreJobRequest.class))).thenReturn(response);

    String restoreJobId = dbBackupRestore.restoreBackup(request);
    assertEquals("restore-job-456", restoreJobId);

    ArgumentCaptor<StartRestoreJobRequest> captor =
        ArgumentCaptor.forClass(StartRestoreJobRequest.class);
    verify(mockBackupClient, times(1)).startRestoreJob(captor.capture());

    StartRestoreJobRequest capturedRequest = captor.getValue();
    assertEquals("restored-table", capturedRequest.metadata().get("targetTableName"));
    assertEquals("KMS", capturedRequest.metadata().get("encryptionType"));
    assertEquals(kmsKeyArn, capturedRequest.metadata().get("kmsMasterKeyArn"));
  }

  @Test
  void testRestoreBackupMissingRole() {
    RestoreRequest request =
        RestoreRequest.builder()
            .backupId("arn:aws:backup:us-west-2:123456789012:recovery-point:789")
            .targetResource("restored-table")
            .build();

    StartRestoreJobResponse response =
        StartRestoreJobResponse.builder().restoreJobId("restore-job-123").build();
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> dbBackupRestore.restoreBackup(request));
  }

  private Restore setupGetRestoreJobTest(
      String restoreJobId, RestoreJobStatus status, boolean includeCompletionDate) {
    return setupGetRestoreJobTest(restoreJobId, status, includeCompletionDate, null);
  }

  private Restore setupGetRestoreJobTest(
      String restoreJobId,
      RestoreJobStatus status,
      boolean includeCompletionDate,
      String statusMessage) {
    Instant creationTime = Instant.now().minusSeconds(300);
    Instant completionTime = Instant.now();

    DescribeRestoreJobResponse.Builder responseBuilder =
        DescribeRestoreJobResponse.builder()
            .restoreJobId(restoreJobId)
            .recoveryPointArn("arn:aws:backup:us-west-2:123456789012:recovery-point:789")
            .createdResourceArn("arn:aws:dynamodb:us-west-2:123456789012:table/restored-table")
            .status(status)
            .creationDate(creationTime);

    if (includeCompletionDate) {
      responseBuilder.completionDate(completionTime);
    }
    if (statusMessage != null) {
      responseBuilder.statusMessage(statusMessage);
    }

    when(mockBackupClient.describeRestoreJob(any(DescribeRestoreJobRequest.class)))
        .thenReturn(responseBuilder.build());

    Restore restore = dbBackupRestore.getRestoreJob(restoreJobId);

    assertNotNull(restore);
    assertEquals(restoreJobId, restore.getRestoreId());
    assertEquals("arn:aws:backup:us-west-2:123456789012:recovery-point:789", restore.getBackupId());
    assertEquals(
        "arn:aws:dynamodb:us-west-2:123456789012:table/restored-table",
        restore.getTargetResource());
    verify(mockBackupClient, times(1)).describeRestoreJob(any(DescribeRestoreJobRequest.class));

    return restore;
  }

  @Test
  void testGetRestore_Job_Running() {
    String restoreJobId = "restore-job-123";
    Restore restore = setupGetRestoreJobTest(restoreJobId, RestoreJobStatus.RUNNING, false);

    assertEquals(RestoreStatus.RESTORING, restore.getStatus());
    assertNotNull(restore.getStartTime());
    assertNull(restore.getEndTime());
  }

  @Test
  void testGetRestore_Job_Completed() {
    String restoreJobId = "restore-job-456";
    Restore restore = setupGetRestoreJobTest(restoreJobId, RestoreJobStatus.COMPLETED, true);

    assertEquals(RestoreStatus.COMPLETED, restore.getStatus());
    assertNotNull(restore.getStartTime());
    assertNotNull(restore.getEndTime());
  }

  @Test
  void testGetRestore_Job_Failed() {
    String restoreJobId = "restore-job-789";
    Restore restore = setupGetRestoreJobTest(restoreJobId, RestoreJobStatus.FAILED, true);

    assertEquals(RestoreStatus.FAILED, restore.getStatus());
    assertNotNull(restore.getStartTime());
    assertNotNull(restore.getEndTime());
  }

  @Test
  void testGetRestore_Job_Failed_WithStatusMessage() {
    String restoreJobId = "restore-job-789";
    String failureMessage = "Table already exists: temp-restore-table";
    Restore restore =
        setupGetRestoreJobTest(restoreJobId, RestoreJobStatus.FAILED, true, failureMessage);

    assertEquals(RestoreStatus.FAILED, restore.getStatus());
    assertEquals(failureMessage, restore.getStatusMessage());
    assertNotNull(restore.getStartTime());
    assertNotNull(restore.getEndTime());
  }

  @Test
  void testGetRestore_Job_Pending() {
    String restoreJobId = "restore-job-pending";
    Restore restore = setupGetRestoreJobTest(restoreJobId, RestoreJobStatus.PENDING, false);

    assertEquals(RestoreStatus.RESTORING, restore.getStatus());
  }

  @Test
  void testMapException() {
    SubstrateSdkException result = dbBackupRestore.mapException(new RuntimeException("test"));
    assertNotNull(result);
  }

  @Test
  void testBuilder() {
    AwsDBBackupRestore.Builder builder = new AwsDBBackupRestore.Builder();
    assertNotNull(builder);

    Assertions.assertThrows(IllegalArgumentException.class, () -> builder.build());
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> builder.withRegion("region").build());

    // Test that building with all required fields creates an instance
    AwsDBBackupRestore instance =
        builder
            .withRegion("us-east-1")
            .withResourceName("my-table")
            .withBackupClient(mockBackupClient)
            .withRetryConfig(RetryConfig.builder().maxAttempts(4).build())
            .build();
    assertNotNull(instance);
    assertEquals("aws", instance.getProviderId());
    instance.close();
    verify(mockBackupClient).close();
  }

  @Test
  void testClose() {
    doNothing().when(mockBackupClient).close();
    dbBackupRestore.close();
    verify(mockBackupClient, times(1)).close();
  }

  @Test
  void testDefaultConstructor() {
    AwsDBBackupRestore dbrestore = new AwsDBBackupRestore();
    Assertions.assertNotNull(dbrestore);
    assertEquals("aws", dbrestore.getProviderId());

    AwsDBBackupRestore.Builder builder = dbrestore.builder();
    Assertions.assertNotNull(builder);
  }

  @Test
  void testBuilderCreatesDefaultClient() {
    // Test that build() creates a default BackupClient when not provided
    // This exercises the backupClient == null branch
    AwsDBBackupRestore.Builder builder = new AwsDBBackupRestore.Builder();

    // Don't provide backupClient - it should create one automatically
    AwsDBBackupRestore instance =
        builder.withRegion("us-east-1").withResourceName("test-table").build();

    assertNotNull(instance);
    assertEquals("aws", instance.getProviderId());
    assertEquals("us-east-1", instance.getRegion());
    assertEquals("test-table", instance.getResourceName());

    // Clean up
    instance.close();
  }

  @Test
  void testBuildBackupClientAppliesRetryConfig() {
    RetryConfig retryConfig =
        RetryConfig.builder()
            .mode(RetryConfig.Mode.FIXED)
            .maxAttempts(4)
            .fixedDelayMillis(100)
            .attemptTimeout(2000L)
            .totalTimeout(10000L)
            .build();
    AwsDBBackupRestore.Builder builder =
        new AwsDBBackupRestore.Builder().withRegion("us-west-2").withRetryConfig(retryConfig);

    try (BackupClient client = AwsDBBackupRestore.Builder.buildBackupClient(builder)) {
      ClientOverrideConfiguration config =
          client.serviceClientConfiguration().overrideConfiguration();
      assertEquals(4, config.retryStrategy().get().maxAttempts());
      assertEquals(Duration.ofMillis(2000), config.apiCallAttemptTimeout().get());
      assertEquals(Duration.ofMillis(10000), config.apiCallTimeout().get());
    }
  }

  @Test
  void testClearingRetryConfigRestoresSdkDefaultsOnNextBuild() {
    var first = BackupClient.builder();
    var second = BackupClient.builder();
    try (MockedStatic<BackupClient> factory = mockStatic(BackupClient.class)) {
      factory.when(BackupClient::builder).thenReturn(first, second);
      AwsDBBackupRestore.Builder builder =
          new AwsDBBackupRestore.Builder().withRegion("us-west-2").withResourceName(TABLE_ARN);
      RetryConfig config = RetryConfig.builder().maxAttempts(4).attemptTimeout(2000L).build();

      try (var configured = builder.withRetryConfig(config).build();
          var defaults = builder.withRetryConfig(null).build()) {
        factory.verify(BackupClient::builder, times(2));
        assertEquals(4, first.overrideConfiguration().retryStrategy().orElseThrow().maxAttempts());
        assertTrue(second.overrideConfiguration().retryStrategy().isEmpty());
        assertTrue(second.overrideConfiguration().apiCallAttemptTimeout().isEmpty());
        assertTrue(second.overrideConfiguration().apiCallTimeout().isEmpty());
      }
    }
  }
}

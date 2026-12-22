package com.salesforce.multicloudj.dbbackuprestore.driver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.dbbackuprestore.client.TestConcreteAbstractDBBackupRestore;
import org.junit.jupiter.api.Test;

/** Unit tests for AbstractDBBackupRestore base class. */
class AbstractDBBackupRestoreTest {

  /** Test the constructor that takes a Builder. */
  @Test
  void testConstructorWithBuilder() {
    TestConcreteAbstractDBBackupRestore.Builder builder =
        new TestConcreteAbstractDBBackupRestore.Builder()
            .withRegion("us-west-2")
            .withResourceName("test-table");
    TestConcreteAbstractDBBackupRestore instance = builder.build();

    assertNotNull(instance);
    assertEquals("mockProviderId", instance.getProviderId());
    assertEquals("us-west-2", instance.getRegion());
    assertEquals("test-table", instance.getResourceName());
  }

  @Test
  void testBuilderWithRetryConfig() {
    RetryConfig retryConfig =
        RetryConfig.builder()
            .mode(RetryConfig.Mode.FIXED)
            .maxAttempts(3)
            .fixedDelayMillis(100)
            .build();
    TestConcreteAbstractDBBackupRestore.Builder builder =
        new TestConcreteAbstractDBBackupRestore.Builder();

    assertSame(builder, builder.withRetryConfig(retryConfig));
    assertSame(retryConfig, builder.getRetryConfig());
  }

  @Test
  void testBuilderWithInvalidRetryConfig() {
    RetryConfig retryConfig = RetryConfig.builder().maxAttempts(0).build();
    TestConcreteAbstractDBBackupRestore.Builder builder =
        new TestConcreteAbstractDBBackupRestore.Builder();

    assertThrows(InvalidArgumentException.class, () -> builder.withRetryConfig(retryConfig));
    assertNull(builder.getRetryConfig());
  }

  @Test
  void testBuilderWithNullRetryConfig() {
    TestConcreteAbstractDBBackupRestore.Builder builder =
        new TestConcreteAbstractDBBackupRestore.Builder()
            .withRetryConfig(RetryConfig.builder().maxAttempts(3).build());

    assertSame(builder, builder.withRetryConfig(null));

    assertNull(builder.getRetryConfig());
  }
}

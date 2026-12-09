package com.salesforce.multicloudj.sts.driver;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class RefreshingCredentialsSuppliersTest {

  @Test
  public void testOfCachesCredentialsWithinRefreshWindow() {
    AtomicInteger calls = new AtomicInteger();
    StsCredentials credentials =
        new StsCredentials("key", "secret", "token", Instant.parse("2999-01-01T00:00:00Z"));
    Supplier<StsCredentials> supplier =
        RefreshingCredentialsSuppliers.of(
            () -> {
              calls.incrementAndGet();
              return credentials;
            },
            Duration.ofSeconds(5));

    Assertions.assertEquals("token", supplier.get().getSecurityToken());
    Assertions.assertEquals("token", supplier.get().getSecurityToken());
    Assertions.assertEquals(1, calls.get());
  }

  @Test
  public void testOfRejectsNullSupplier() {
    Assertions.assertThrows(
        InvalidArgumentException.class, () -> RefreshingCredentialsSuppliers.of(null, null));
  }
}

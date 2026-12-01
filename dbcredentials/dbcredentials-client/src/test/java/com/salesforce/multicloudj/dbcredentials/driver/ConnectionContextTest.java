package com.salesforce.multicloudj.dbcredentials.driver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;

class ConnectionContextTest {
  @Test
  void explicitTargetsAndAuthenticationOptionsOverrideClientDefaultsWithoutAliasingInputs() {
    var endpoints =
        new ArrayList<>(
            List.of(
                new ConnectionContext.Host("first.example", 5432),
                new ConnectionContext.Host("second.example", 6543)));
    var options =
        new HashMap<>(
            Map.of("region", "request-region", "multicloudj.jdbc.authHost", "signing.example"));
    var deadline = Deadline.afterMillis(5000);
    var request =
        GetDbCredentialsRequest.builder()
            .databaseEngine("postgresql")
            .database("application")
            .hosts(endpoints)
            .username("account")
            .authenticationOptions(options)
            .deadline(deadline)
            .cacheTtlMillis(0L)
            .retryBackoffMillis(0)
            .build();
    endpoints.clear();
    options.put("region", "changed-region");
    var rejected = new DbCredentials("old-account", "private-password", Instant.EPOCH, "v1");
    var target = ConnectionContext.forRequest(request, Map.of("region", "client-region"), rejected);
    assertThat(target.hosts()).hasSize(2);
    assertThat(target.databaseEngine()).isEqualTo("postgresql");
    assertThat(target.database()).isEqualTo("application");
    assertThat(target.username()).isEqualTo("account");
    assertThat(target.option("region")).isEqualTo("request-region");
    assertThat(target.option("authHost")).isEqualTo("signing.example");
    assertThat(target.deadline()).isSameAs(deadline);
    assertThat(target.previousCredentials()).isSameAs(rejected);
    assertThat(target.retryBackoffMillis()).isZero();
    assertThat(target.withDefaultRegion("fallback").option("region")).isEqualTo("request-region");
    assertThat(target.toString()).doesNotContain("account", "example", "private-");
    assertThatThrownBy(() -> target.hosts().clear())
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  void snapshotsInheritedPropertiesAndCredentialsBeforeTheCallerMutatesThem() {
    Properties defaults = new Properties();
    defaults.setProperty("multicloudj.jdbc.region", "inherited");
    Properties supplied = new Properties(defaults);
    supplied.setProperty("user", "account");
    supplied.setProperty("password", "private-password");
    var target =
        new ConnectionContext(
            "postgresql",
            "database",
            List.of(new ConnectionContext.Host("host", 5432)),
            supplied,
            Deadline.afterMillis(1000),
            30000,
            100);
    supplied.setProperty("user", "modified");
    defaults.setProperty("multicloudj.jdbc.region", "modified");
    target.properties().setProperty("password", "modified");
    assertThat(target.username()).isEqualTo("account");
    assertThat(target.password()).isEqualTo("private-password");
    assertThat(target.withDefaultRegion("fallback").option("region")).isEqualTo("inherited");
    var noProperties =
        new ConnectionContext(
            "postgresql", null, List.of(), null, Deadline.afterMillis(1000), 30000, 100);
    assertThat(noProperties.properties()).isEmpty();
  }

  @Test
  void rejectsInvalidEndpointsAndCacheSettingsBeforeCredentialResolution() {
    for (var endpoint :
        List.of(
            new Object[] {"", 5432},
            new Object[] {" ", 5432},
            new Object[] {"host", 0},
            new Object[] {"host", 65536})) {
      assertThatThrownBy(
              () -> new ConnectionContext.Host((String) endpoint[0], (Integer) endpoint[1]))
          .isInstanceOf(InvalidArgumentException.class);
    }
    for (var limits :
        List.of(
            new long[] {-1, 100},
            new long[] {300001, 100},
            new long[] {30000, -1},
            new long[] {30000, 5001})) {
      var request =
          GetDbCredentialsRequest.builder()
              .host("host")
              .cacheTtlMillis(limits[0])
              .retryBackoffMillis((int) limits[1])
              .build();
      assertThatThrownBy(() -> ConnectionContext.forRequest(request, Map.of(), null))
          .isInstanceOf(InvalidArgumentException.class);
    }
    for (String host : new String[] {null, "", " "}) {
      assertThatThrownBy(
              () ->
                  ConnectionContext.forRequest(
                      GetDbCredentialsRequest.builder().host(host).build(), Map.of(), null))
          .isInstanceOf(InvalidArgumentException.class);
    }
  }
}

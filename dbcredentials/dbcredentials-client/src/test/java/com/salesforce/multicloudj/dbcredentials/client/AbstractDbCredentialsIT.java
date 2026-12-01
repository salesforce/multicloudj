package com.salesforce.multicloudj.dbcredentials.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.dbcredentials.driver.AbstractDbCredentials;
import com.salesforce.multicloudj.dbcredentials.driver.GetDbCredentialsRequest;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Public-client conformance shared by every credential provider. */
public abstract class AbstractDbCredentialsIT {
  protected abstract AbstractDbCredentials provider();

  protected abstract void configure(Properties options);

  protected static class TestClient extends DbCredentialsClient {
    public TestClient(AbstractDbCredentials provider) {
      super(provider, null);
    }
  }

  @Test
  void resolvesCredentialsAndRefreshesRejectedGenerationForBothEngines() {
    for (String engine : new String[] {"postgresql", "mariadb"}) {
      Properties options = new Properties();
      configure(options);
      Map<String, String> authentication =
          options.stringPropertyNames().stream()
              .collect(Collectors.toMap(key -> key, options::getProperty));
      var request =
          GetDbCredentialsRequest.builder()
              .host("database.example")
              .port(engine.equals("postgresql") ? 5432 : 3306)
              .databaseEngine(engine)
              .database("application")
              .username("application")
              .authenticationOptions(authentication)
              .build();
      var client = new TestClient(provider());
      var first = client.getCredentials(request);
      assertThat(first.username()).isEqualTo("application");
      assertThat(first.password()).isNotBlank();
      var refreshed = client.refreshCredentials(request, first);
      assertThat(refreshed.username()).isEqualTo("application");
      assertThat(refreshed.password()).isNotBlank();
      assertThat(refreshed.toString()).doesNotContain(refreshed.password());
    }
  }

  @Test
  void invalidInputHasCloudNeutralClassification() {
    assertThatThrownBy(
            () ->
                new TestClient(provider())
                    .getCredentials(
                        GetDbCredentialsRequest.builder().username("application").build()))
        .isInstanceOf(InvalidArgumentException.class);
  }
}

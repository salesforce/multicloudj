package com.salesforce.multicloudj.dbcredentials.aws;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.dbcredentials.client.DbCredentialsClient;
import com.salesforce.multicloudj.dbcredentials.driver.GetDbCredentialsRequest;
import java.io.IOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.exception.SdkClientException;

class AwsDbCredentialsTest {
  @Test
  void publicClientSignsWithTheDefaultSdkChainsAndPicksUpRotatedSessionCredentials() {
    Map<String, String> values =
        Map.of(
            "aws.accessKeyId", "fixture-access",
            "aws.secretAccessKey", "fixture-secret",
            "aws.sessionToken", "fixture-session-1",
            "aws.region", "us-west-2");
    Map<String, String> previous = new HashMap<>();
    values.forEach((key, value) -> previous.put(key, System.setProperty(key, value)));
    try {
      var client = DbCredentialsClient.builder("aws").build();
      var request =
          GetDbCredentialsRequest.builder()
              .host("database.example")
              .port(6543)
              .username("application")
              .build();
      Instant started = Instant.now();
      var first = client.getCredentials(request);
      assertThat(first.getUsername()).isEqualTo("application");
      assertThat(first.getExpiresAt())
          .isBetween(started.plusSeconds(899), Instant.now().plusSeconds(901));
      assertThat(first.getVersion()).isNull();
      assertThat(decoded(first.getPassword()))
          .startsWith("database.example:6543/?")
          .contains(
              "DBUser=application",
              "X-Amz-Credential=fixture-access/",
              "/us-west-2/rds-db/aws4_request",
              "X-Amz-Security-Token=fixture-session-1");
      System.setProperty("aws.sessionToken", "fixture-session-2");
      var fresh = client.refreshCredentials(request, first);
      assertThat(decoded(fresh.getPassword()))
          .contains("X-Amz-Security-Token=fixture-session-2")
          .doesNotContain("fixture-session-1");
      var overridden =
          client.getCredentials(
              request.toBuilder()
                  .authenticationOptions(
                      Map.of(
                          "authUser",
                          "signing-account",
                          "authRegion",
                          "ap-southeast-2",
                          "authHost",
                          "auth.example"))
                  .build());
      assertThat(overridden.getUsername()).isEqualTo("signing-account");
      assertThat(decoded(overridden.getPassword()))
          .startsWith("auth.example:6543/?")
          .contains("DBUser=signing-account", "/ap-southeast-2/rds-db/aws4_request");
    } finally {
      previous.forEach(
          (key, value) -> {
            if (value == null) {
              System.clearProperty(key);
            } else {
              System.setProperty(key, value);
            }
          });
    }
  }

  @Test
  void nativeFailuresAreClassifiedWithoutCredentialBearingMessagesOrCauses() {
    var provider = new AwsDbCredentials();
    for (Throwable failure :
        new Throwable[] {
          new IllegalArgumentException("private-value"), new IllegalStateException("private-value")
        }) {
      assertThat(provider.mapException(failure))
          .isInstanceOf(InvalidArgumentException.class)
          .hasMessage("Invalid database authentication configuration")
          .hasNoCause();
    }
    assertThat(provider.mapException(SdkClientException.create("private-identity")))
        .isInstanceOf(UnAuthorizedException.class)
        .hasMessage("Database identity could not be resolved")
        .hasNoCause();
    assertThat(provider.mapException(new IOException("private-response")))
        .isInstanceOf(UnknownException.class)
        .hasMessage("Database credential operation failed")
        .hasNoCause();
    for (String id : new String[] {null, "", " "}) {
      assertThatThrownBy(() -> provider.builder().providerId(id))
          .isInstanceOf(InvalidArgumentException.class);
    }
  }

  private static String decoded(String token) {
    return URLDecoder.decode(token, StandardCharsets.UTF_8);
  }
}

package com.salesforce.multicloudj.dbcredentials.aws;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.salesforce.multicloudj.dbcredentials.driver.ConnectionContext;
import com.salesforce.multicloudj.dbcredentials.driver.CredentialTestContexts;
import com.salesforce.multicloudj.dbcredentials.driver.Deadline;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.rds.RdsUtilities;
import software.amazon.awssdk.services.rds.model.GenerateAuthenticationTokenRequest;

class AwsRdsIamTokenProviderTest {
  @Test
  void mariaDbUsesItsNativeTargetAndDefaultPort() throws Exception {
    AtomicReference<GenerateAuthenticationTokenRequest> signed = new AtomicReference<>();
    AwsRdsIamTokenProvider provider =
        new AwsRdsIamTokenProvider(
            () -> "us-east-2",
            request -> {
              signed.set(request);
              return "mariadb-token";
            });
    provider.token(
        CredentialTestContexts.from("jdbc:mariadb://maria.example/app?user=maria-user", null));
    assertThat(signed.get().hostname()).isEqualTo("maria.example");
    assertThat(signed.get().port()).isEqualTo(3306);
    assertThat(signed.get().username()).isEqualTo("maria-user");
  }

  @Test
  void signsForEffectiveTargetAndExplicitAuthenticationOverrides() throws Exception {
    AtomicReference<GenerateAuthenticationTokenRequest> signed = new AtomicReference<>();
    AwsRdsIamTokenProvider provider =
        new AwsRdsIamTokenProvider(
            () -> "us-east-2",
            request -> {
              signed.set(request);
              return "token";
            });
    ConnectionContext context =
        CredentialTestContexts.from(
            "jdbc:postgresql://actual.example:6543/otherdb?user=actual-user", null);
    provider.token(context);
    assertThat(signed.get().hostname()).isEqualTo("actual.example");
    assertThat(signed.get().port()).isEqualTo(6543);
    assertThat(signed.get().username()).isEqualTo("actual-user");
    provider.token(
        CredentialTestContexts.from(
            "jdbc:postgresql://actual/db?user=original"
                + "&multicloudj.jdbc.authHost=auth.example&multicloudj.jdbc.authPort=6432"
                + "&multicloudj.jdbc.authUser=auth-user&multicloudj.jdbc.authRegion=ap-southeast-2",
            null));
    assertThat(signed.get().hostname()).isEqualTo("auth.example");
    assertThat(signed.get().port()).isEqualTo(6432);
    assertThat(signed.get().username()).isEqualTo("auth-user");
    assertThat(signed.get().region()).isEqualTo(Region.AP_SOUTHEAST_2);
  }

  @Test
  void ambiguousMultihostIamFailsBeforeSigning() throws Exception {
    AwsRdsIamTokenProvider provider =
        new AwsRdsIamTokenProvider(
            () -> "us-east-2",
            request -> {
              throw new AssertionError("Must not sign for an ambiguous target");
            });
    ConnectionContext context =
        CredentialTestContexts.from("jdbc:postgresql://one,two/db?user=user", null);
    assertThatThrownBy(() -> provider.token(context)).hasMessageContaining("authHost");
  }

  @Test
  void signsDatabaseTokenWithSdkV2AndSessionCredentials() throws Exception {
    RdsUtilities utilities =
        RdsUtilities.builder()
            .region(Region.US_EAST_2)
            .credentialsProvider(
                StaticCredentialsProvider.create(
                    AwsSessionCredentials.create(
                        "fixture-access", "fixture-secret", "fixture-session")))
            .build();
    AwsRdsIamTokenProvider provider =
        new AwsRdsIamTokenProvider(
            () -> "us-east-2", request -> utilities.generateAuthenticationToken(request));
    String token = URLDecoder.decode(provider.token(target()), StandardCharsets.UTF_8);
    assertThat(token)
        .startsWith("database.example.com:5432/?")
        .contains(
            "Action=connect",
            "DBUser=user+name",
            "X-Amz-Algorithm=AWS4-HMAC-SHA256",
            "X-Amz-Expires=900",
            "/us-east-2/rds-db/aws4_request",
            "X-Amz-Security-Token=fixture-session");
  }

  private ConnectionContext target() throws Exception {
    return CredentialTestContexts.from(
        "jdbc:postgresql://database.example.com/db?user=user%2Bname", null);
  }

  @Test
  void explicitRegionOverridesStandardRegionChain() throws Exception {
    AtomicReference<GenerateAuthenticationTokenRequest> signed = new AtomicReference<>();
    var provider =
        new AwsRdsIamTokenProvider(
            () -> "us-east-2",
            request -> {
              signed.set(request);
              return "token";
            });
    provider.token(
        CredentialTestContexts.from(
            "jdbc:postgresql://db/app?user=app&multicloudj.jdbc.region=ap-southeast-2", null));
    assertThat(signed.get().region()).isEqualTo(Region.AP_SOUTHEAST_2);
    provider.token(target());
    assertThat(signed.get().region()).isEqualTo(Region.US_EAST_2);
  }

  @Test
  void resolvesFreshCredentialsWhenSigningEachNewToken() throws Exception {
    AtomicInteger generation = new AtomicInteger();
    RdsUtilities utilities =
        RdsUtilities.builder()
            .region(Region.US_EAST_2)
            .credentialsProvider(
                () ->
                    AwsBasicCredentials.create("access-" + generation.incrementAndGet(), "secret"))
            .build();
    AwsRdsIamTokenProvider provider =
        new AwsRdsIamTokenProvider(
            () -> "us-east-2", request -> utilities.generateAuthenticationToken(request));
    assertThat(provider.token(target())).contains("X-Amz-Credential=access-1");
    assertThat(provider.token(target())).contains("X-Amz-Credential=access-2");
  }

  @Test
  void validatesAuthenticationOverridesBeforeSigning() throws Exception {
    var provider =
        new AwsRdsIamTokenProvider(
            () -> "us-east-2",
            request -> {
              throw new AssertionError();
            });
    for (String port : new String[] {"bad", "65536", "0"}) {
      var context =
          CredentialTestContexts.from(
              "jdbc:postgresql://db/app?user=app&multicloudj.jdbc.authPort=" + port, null);
      assertThatThrownBy(() -> provider.token(context))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("authPort")
          .hasNoCause();
    }
  }

  @Test
  void rejectsTargetsWithoutAccountsOrEndpointsAndResolvesBlankRegionThroughTheChain() {
    AtomicReference<GenerateAuthenticationTokenRequest> signed = new AtomicReference<>();
    var provider =
        new AwsRdsIamTokenProvider(
            () -> "us-east-2",
            request -> {
              signed.set(request);
              return "token";
            });
    var options = new Properties();
    options.setProperty("multicloudj.jdbc.region", " ");
    var noHosts =
        new ConnectionContext(
            "postgresql", "db", List.of(), options, Deadline.afterMillis(1000), 30000, 100);
    assertThatThrownBy(() -> provider.token(noHosts)).hasMessageContaining("target");
    for (String user : new String[] {null, "", " "}) {
      if (user == null) {
        options.remove("user");
      } else {
        options.setProperty("user", user);
      }
      var target =
          new ConnectionContext(
              "postgresql",
              "db",
              List.of(new ConnectionContext.Host("host", 5432)),
              options,
              Deadline.afterMillis(1000),
              30000,
              100);
      assertThatThrownBy(() -> provider.token(target)).hasMessageContaining("username");
    }
    options.setProperty("user", "account");
    var target =
        new ConnectionContext(
            "postgresql",
            "db",
            List.of(new ConnectionContext.Host("host", 5432)),
            options,
            Deadline.afterMillis(1000),
            30000,
            100);
    assertThat(provider.token(target)).isEqualTo("token");
    assertThat(signed.get().region()).isEqualTo(Region.US_EAST_2);
  }
}

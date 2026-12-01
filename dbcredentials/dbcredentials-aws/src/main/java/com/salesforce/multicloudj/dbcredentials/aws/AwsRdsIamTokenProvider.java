package com.salesforce.multicloudj.dbcredentials.aws;

import com.salesforce.multicloudj.dbcredentials.driver.ConnectionContext;
import java.util.function.Function;
import java.util.function.Supplier;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.regions.providers.DefaultAwsRegionProviderChain;
import software.amazon.awssdk.services.rds.RdsUtilities;
import software.amazon.awssdk.services.rds.model.GenerateAuthenticationTokenRequest;

/**
 * SDK v2 signing for the effective JDBC target using standard AWS credentials and region chains.
 */
final class AwsRdsIamTokenProvider {
  static final AwsRdsIamTokenProvider INSTANCE =
      new AwsRdsIamTokenProvider(
          () -> DefaultAwsRegionProviderChain.builder().build().getRegion().id(),
          request ->
              RdsUtilities.builder()
                  .region(request.region())
                  .credentialsProvider(Credentials.INSTANCE)
                  .build()
                  .generateAuthenticationToken(request));

  // Resolve credentials lazily, only for an AWS connection. The SDK refreshes temporary
  // credentials.
  private static final class Credentials {
    private static final DefaultCredentialsProvider INSTANCE =
        DefaultCredentialsProvider.builder().build();
  }

  private final Supplier<String> region;
  private final Function<GenerateAuthenticationTokenRequest, String> signer;

  AwsRdsIamTokenProvider(
      Supplier<String> region, Function<GenerateAuthenticationTokenRequest, String> signer) {
    this.region = region;
    this.signer = signer;
  }

  String token(ConnectionContext context) {
    return sign(context);
  }

  private String sign(ConnectionContext context) {
    String region = option(context, "authRegion", option(context, "region", null));
    if (region == null || region.isBlank()) {
      region = this.region.get();
    }
    if (context.hosts().isEmpty()) {
      throw new IllegalStateException("AWS IAM requires a JDBC target");
    }
    if (context.hosts().size() > 1 && context.option("authHost") == null) {
      throw new IllegalStateException(
          "Multi-host IAM requires an explicit multicloudj.jdbc.authHost");
    }
    String host = option(context, "authHost", context.hosts().get(0).hostname());
    String user = option(context, "authUser", context.username());
    String configuredPort =
        option(context, "authPort", Integer.toString(context.hosts().get(0).port()));
    if (user == null || user.isBlank()) {
      throw new IllegalStateException("AWS IAM requires a username");
    }
    int port;
    try {
      port = Integer.parseInt(configuredPort);
    } catch (NumberFormatException e) {
      throw new IllegalStateException("multicloudj.jdbc.authPort must be 1..65535");
    }
    if (port < 1 || port > 65535) {
      throw new IllegalStateException("multicloudj.jdbc.authPort must be 1..65535");
    }
    return signer.apply(
        GenerateAuthenticationTokenRequest.builder()
            .hostname(host)
            .port(port)
            .username(user)
            .region(Region.of(region))
            .build());
  }

  private String option(ConnectionContext context, String name, String fallback) {
    return context.option(name) != null ? context.option(name) : fallback;
  }
}

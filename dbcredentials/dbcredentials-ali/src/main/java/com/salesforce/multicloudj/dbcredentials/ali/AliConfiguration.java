package com.salesforce.multicloudj.dbcredentials.ali;

import com.salesforce.multicloudj.dbcredentials.driver.ConnectionContext;
import java.util.Map;
import java.util.function.Function;

/** Standard Alibaba identity environment, overridden by explicit connection options. */
final class AliConfiguration {
  private final Function<String, String> environment;
  private final String endpoint;
  private final String proxyEndpoint;

  AliConfiguration(Function<String, String> environment) {
    this(environment, null, null);
  }

  private AliConfiguration(
      Function<String, String> environment, String endpoint, String proxyEndpoint) {
    this.environment = environment;
    this.endpoint = endpoint;
    this.proxyEndpoint = proxyEndpoint;
  }

  String endpoint() {
    return endpoint;
  }

  String proxyEndpoint() {
    return proxyEndpoint;
  }

  String required(String name) {
    String value = optional(name);
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException("Missing Ali configuration: " + name);
    }
    return value;
  }

  String optional(String name) {
    return environment.apply(name);
  }

  AliConfiguration forConnection(ConnectionContext context) {
    Map<String, String> options =
        Map.of(
            "ALIBABA_CLOUD_ROLE_ARN",
            "roleArn",
            "ALIBABA_CLOUD_OIDC_PROVIDER_ARN",
            "oidcProviderArn",
            "ALIBABA_CLOUD_OIDC_TOKEN_FILE",
            "oidcTokenFile",
            "ALIBABA_CLOUD_ROLE_SESSION_NAME",
            "roleSessionName");
    return new AliConfiguration(
        name -> {
          String option = options.containsKey(name) ? context.option(options.get(name)) : null;
          return option != null ? option : optional(name);
        },
        context.option("endpoint"),
        context.option("proxyEndpoint"));
  }

  AliConfiguration withRegion(String region) {
    return new AliConfiguration(
        name -> name.equals("ALIBABA_CLOUD_REGION_ID") ? region : optional(name),
        endpoint,
        proxyEndpoint);
  }

  String region() {
    String region = required("ALIBABA_CLOUD_REGION_ID");
    if (!region.matches("[a-z0-9-]+")) {
      throw new IllegalArgumentException("Invalid Ali region");
    }
    return region;
  }

  record Identity(
      String region,
      String role,
      String provider,
      String tokenFile,
      String sessionName,
      String endpoint,
      String proxy) {}

  Identity identity() {
    return new Identity(
        region(),
        optional("ALIBABA_CLOUD_ROLE_ARN"),
        optional("ALIBABA_CLOUD_OIDC_PROVIDER_ARN"),
        optional("ALIBABA_CLOUD_OIDC_TOKEN_FILE"),
        optional("ALIBABA_CLOUD_ROLE_SESSION_NAME"),
        endpoint,
        proxyEndpoint);
  }
}

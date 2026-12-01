package com.salesforce.multicloudj.dbcredentials.driver;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Properties;

/** Builds credential requests from familiar fixture strings without any native JDBC dependency. */
public final class CredentialTestContexts {
  private CredentialTestContexts() {}

  public static ConnectionContext from(String fixture, Properties input) {
    URI uri = URI.create(fixture.substring("jdbc:".length()));
    Properties options = new Properties();
    if (input != null) {
      options.putAll(input);
      for (String key : input.stringPropertyNames()) {
        options.setProperty(key, input.getProperty(key));
      }
    }
    if (uri.getRawQuery() != null) {
      for (String pair : uri.getRawQuery().split("&")) {
        String[] parts = pair.split("=", 2);
        options.setProperty(
            URLDecoder.decode(parts[0], StandardCharsets.UTF_8),
            parts.length > 1 ? URLDecoder.decode(parts[1], StandardCharsets.UTF_8) : "");
      }
    }
    var hosts =
        Arrays.stream(uri.getRawAuthority().split(","))
            .map(
                authority -> {
                  URI endpoint = URI.create("fixture://" + authority);
                  return new ConnectionContext.Host(
                      endpoint.getHost(),
                      endpoint.getPort() > 0
                          ? endpoint.getPort()
                          : (uri.getScheme().equals("postgresql") ? 5432 : 3306));
                })
            .toList();
    return new ConnectionContext(
        uri.getScheme(),
        uri.getPath().replaceFirst("^/", ""),
        hosts,
        options,
        Deadline.afterMillis(
            Long.parseLong(options.getProperty("multicloudj.jdbc.acquireTimeoutMs", "30000"))),
        Long.parseLong(options.getProperty("multicloudj.jdbc.cacheTtlMs", "30000")),
        Integer.parseInt(options.getProperty("multicloudj.jdbc.retryBackoffMs", "100")));
  }
}

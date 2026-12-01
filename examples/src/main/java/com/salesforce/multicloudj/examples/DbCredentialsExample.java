package com.salesforce.multicloudj.examples;

import com.salesforce.multicloudj.dbcredentials.client.DbCredentialsClient;
import com.salesforce.multicloudj.dbcredentials.driver.GetDbCredentialsRequest;

/** Resolve database credentials independently of a JDBC driver or connection pool. */
public final class DbCredentialsExample {
  private DbCredentialsExample() {}

  public static void main(String[] args) {
    if (args.length != 4) {
      throw new IllegalArgumentException(
          "Usage: DbCredentialsExample <provider> <region> <host> <port>");
    }
    var client = DbCredentialsClient.builder(args[0]).withRegion(args[1]).build();
    var request =
        GetDbCredentialsRequest.builder()
            .host(args[2])
            .port(Integer.parseInt(args[3]))
            .username("application")
            .build();
    client.getCredentials(request);
  }
}

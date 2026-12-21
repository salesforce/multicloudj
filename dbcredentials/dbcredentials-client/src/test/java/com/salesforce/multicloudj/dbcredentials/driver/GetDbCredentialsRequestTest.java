package com.salesforce.multicloudj.dbcredentials.driver;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class GetDbCredentialsRequestTest {
  @Test
  void omittedPortDefaultsToTheEngineListener() {
    assertThat(GetDbCredentialsRequest.builder().host("db").build().getPort()).isEqualTo(5432);
    for (String engine : new String[] {"mysql", "MariaDB"}) {
      assertThat(
              GetDbCredentialsRequest.builder().host("db").databaseEngine(engine).build().getPort())
          .isEqualTo(3306);
    }
    assertThat(
            GetDbCredentialsRequest.builder().host("db").databaseEngine("other").build().getPort())
        .isEqualTo(5432);
    assertThat(
            GetDbCredentialsRequest.builder()
                .host("db")
                .databaseEngine("mariadb")
                .port(6543)
                .build()
                .getPort())
        .isEqualTo(6543);
  }
}

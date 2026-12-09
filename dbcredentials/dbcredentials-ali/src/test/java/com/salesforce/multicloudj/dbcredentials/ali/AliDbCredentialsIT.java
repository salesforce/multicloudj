package com.salesforce.multicloudj.dbcredentials.ali;

import com.salesforce.multicloudj.dbcredentials.client.AbstractDbCredentialsIT;
import com.salesforce.multicloudj.dbcredentials.driver.AbstractDbCredentials;
import java.util.Properties;
import org.junit.jupiter.api.Disabled;

/** Record real KMS responses on the dedicated provider integration machines. */
@Disabled("Requires dedicated-machine WireMock recording before replay can be enabled")
class AliDbCredentialsIT extends AbstractDbCredentialsIT {
  @Override
  protected AbstractDbCredentials provider() {
    return new AliDbCredentials();
  }

  @Override
  protected void configure(Properties options) {
    options.setProperty(
        "multicloudj.jdbc.secretName", System.getenv("MULTICLOUDJ_JDBC_SECRET_NAME"));
    options.setProperty("multicloudj.jdbc.region", System.getenv("ALIBABA_CLOUD_REGION_ID"));
  }
}

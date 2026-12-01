package com.salesforce.multicloudj.dbcredentials.aws;

import com.salesforce.multicloudj.dbcredentials.client.AbstractDbCredentialsIT;
import com.salesforce.multicloudj.dbcredentials.driver.AbstractDbCredentials;
import java.util.Properties;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.rds.RdsUtilities;

/** Tokens are signed locally; no cloud endpoint or recording is involved. */
class AwsDbCredentialsIT extends AbstractDbCredentialsIT {
  @Override
  protected AbstractDbCredentials provider() {
    var signer =
        new AwsRdsIamTokenProvider(
            () -> "us-east-1",
            request ->
                RdsUtilities.builder()
                    .region(Region.US_EAST_1)
                    .credentialsProvider(
                        StaticCredentialsProvider.create(
                            AwsBasicCredentials.create("fixture-access", "fixture-secret")))
                    .build()
                    .generateAuthenticationToken(request));
    return new AwsDbCredentials(signer::token);
  }

  @Override
  protected void configure(Properties options) {}
}

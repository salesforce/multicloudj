package com.salesforce.multicloudj.dbcredentials.gcp;

import static com.github.tomakehurst.wiremock.client.WireMock.containing;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder;
import com.github.tomakehurst.wiremock.common.FileSource;
import com.github.tomakehurst.wiremock.extension.Parameters;
import com.github.tomakehurst.wiremock.extension.StubMappingTransformer;
import com.github.tomakehurst.wiremock.http.ResponseDefinition;
import com.github.tomakehurst.wiremock.stubbing.StubMapping;

/** Redacts credentials before WireMock persists a recorded request or response. */
public final class GcpOAuthRecordingTransformer extends StubMappingTransformer {
  private static final ObjectMapper JSON = new ObjectMapper();

  @Override
  public String getName() {
    return "jdbc-oauth-redaction";
  }

  @Override
  public StubMapping transform(StubMapping mapping, FileSource files, Parameters parameters) {
    try {
      ResponseDefinition original = mapping.getResponse();
      var source = JSON.readTree(original.getBody());
      var sanitized = JSON.createObjectNode();
      if (source.has("access_token")) {
        sanitized.put("access_token", "fixture-login-token");
      }
      for (String key : new String[] {"expires_in", "token_type", "scope", "error"}) {
        if (source.has(key)) {
          sanitized.set(key, source.get(key));
        }
      }
      mapping.setRequest(
          post(urlPathEqualTo("/token"))
              .withRequestBody(containing("grant_type=refresh_token"))
              .build()
              .getRequest());
      mapping.setResponse(
          new ResponseDefinitionBuilder()
              .withStatus(original.getStatus())
              .withHeader("Content-Type", "application/json")
              .withBody(JSON.writeValueAsString(sanitized))
              .build());
      return mapping;
    } catch (Exception failure) {
      throw new IllegalStateException("Unable to sanitize OAuth recording");
    }
  }
}

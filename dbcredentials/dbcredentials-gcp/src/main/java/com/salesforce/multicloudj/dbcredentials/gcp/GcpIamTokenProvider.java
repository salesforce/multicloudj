package com.salesforce.multicloudj.dbcredentials.gcp;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.salesforce.multicloudj.dbcredentials.driver.ConnectionContext;
import com.salesforce.multicloudj.dbcredentials.driver.DbCredentials;
import com.salesforce.multicloudj.dbcredentials.driver.RefreshMode;
import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/** Cloud SQL OAuth login tokens obtained from scoped, refreshable ADC. */
final class GcpIamTokenProvider {
  static final String LOGIN_SCOPE = "https://www.googleapis.com/auth/sqlservice.login";

  @FunctionalInterface
  interface CredentialsFactory {
    GoogleCredentials get() throws IOException;
  }

  private final CredentialsFactory factory;
  private final Clock clock;
  private final ReentrantLock refreshLock = new ReentrantLock();
  private GoogleCredentials credentials;
  private AccessToken lastToken;
  private long generation;

  GcpIamTokenProvider() {
    this(GoogleCredentials::getApplicationDefault, Clock.systemUTC());
  }

  GcpIamTokenProvider(CredentialsFactory factory, Clock clock) {
    this.factory = factory;
    this.clock = clock;
  }

  DbCredentials resolve(ConnectionContext context, RefreshMode mode, String user) {
    boolean locked = false;
    try {
      locked = refreshLock.tryLock(context.deadline().remainingNanos(), TimeUnit.NANOSECONDS);
      if (!locked) {
        throw context.deadline().timeout();
      }
      if (credentials == null) {
        credentials = Objects.requireNonNull(factory.get()).createScoped(List.of(LOGIN_SCOPE));
      }
      context.deadline().remainingNanos();
      AccessToken current = credentials.getAccessToken();
      observe(current);
      Instant expiry =
          current == null || current.getExpirationTime() == null
              ? null
              : current.getExpirationTime().toInstant();
      boolean failedGeneration =
          mode == RefreshMode.FORCE_REFRESH
              && (current == null
                  || context.previousCredentials() == null
                  || (context.previousCredentials().version() != null
                      ? context.previousCredentials().version().equals("gcp-" + generation)
                      : Objects.equals(
                          current.getTokenValue(), context.previousCredentials().password())));
      boolean expiring =
          current != null && (expiry == null || !expiry.isAfter(clock.instant().plusSeconds(60)));
      if (failedGeneration || expiring) {
        credentials.refresh();
      } else {
        credentials.refreshIfExpired();
      }
      AccessToken token = credentials.getAccessToken();
      if (token == null
          || token.getTokenValue() == null
          || token.getTokenValue().isBlank()
          || (token.getExpirationTime() != null
              && !token.getExpirationTime().toInstant().isAfter(clock.instant()))) {
        throw new IllegalStateException("No usable database login token returned");
      }
      observe(credentials.getAccessToken());
      context.deadline().remainingNanos();
      // Tokens belong to the IAM identity, not to a global database username or host.
      return new DbCredentials(
          user,
          token.getTokenValue(),
          token.getExpirationTime() == null ? null : token.getExpirationTime().toInstant(),
          "gcp-" + generation);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new GcpCredentialException(interrupted);
    } catch (IOException checked) {
      throw new GcpCredentialException(checked);
    } finally {
      if (locked) {
        refreshLock.unlock();
      }
    }
  }

  private void observe(AccessToken token) {
    if (token != null && token != lastToken) {
      lastToken = token;
      generation++;
    }
  }
}

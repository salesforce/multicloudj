package com.salesforce.multicloudj.blob.gcp;

import com.google.api.client.http.GenericUrl;
import com.salesforce.multicloudj.common.observability.ClientMetrics;
import java.util.ArrayList;
import java.util.List;

/**
 * Names Cloud Storage HTTP requests for the request duration metric.
 *
 * <p>Every Cloud Storage request goes to the same host, so the name is derived from the API path
 * and method: {@code storage.objects.get}, {@code storage.objects.insert}, {@code
 * storage.xml.uploadPart}, and so on. Bucket names and object keys are never included, which
 * keeps the number of distinct names small and fixed.
 *
 * <p>JSON API paths are {@code /storage/v1/b[/{bucket}[/o[/{object}[/...]]]]}, with {@code
 * /upload}, {@code /download} and {@code /batch} prefixes for media uploads, media downloads and
 * batch requests. Requests that are not JSON API paths come from the XML API, which multipart
 * uploads use, and are named by their {@code uploads}, {@code uploadId} and {@code partNumber}
 * query parameters.
 */
final class GcsRequestNames {

  private static final String PREFIX = "storage.";

  private GcsRequestNames() {}

  /**
   * Describes a Cloud Storage request: its operation name, HTTP method, host, and URL template.
   *
   * @param method the HTTP method
   * @param url the request URL
   * @return the request description
   */
  static ClientMetrics.RequestInfo describe(String method, GenericUrl url) {
    return ClientMetrics.RequestInfo.of(name(method, url))
        .withHttpMethod(method)
        .withUrlTemplate(urlTemplate(url))
        .withServerAddress(url.getHost());
  }

  /**
   * Returns the request path with bucket names and object keys replaced by {@code {bucket}} and
   * {@code {object}}, e.g. {@code /storage/v1/b/{bucket}/o/{object}}.
   */
  static String urlTemplate(GenericUrl url) {
    List<String> parts = segments(url);
    String first = parts.isEmpty() ? "" : parts.get(0);
    return switch (first) {
      case "batch" -> "/batch/storage/v1";
      case "upload" -> "/upload/storage/v1/b/{bucket}/o";
      case "download" -> "/download/storage/v1/b/{bucket}/o/{object}";
      case "storage" -> jsonApiTemplate(parts, 2);
      default -> parts.size() <= 1 ? "/{bucket}" : "/{bucket}/{object}";
    };
  }

  /**
   * Returns the non-empty path segments. The SDK builds some URLs with a doubled slash, e.g. the
   * batch endpoint {@code https://storage.googleapis.com//batch/storage/v1}, so empty segments are
   * dropped wherever they appear.
   */
  private static List<String> segments(GenericUrl url) {
    List<String> parts = url.getPathParts();
    if (parts == null) {
      return List.of();
    }
    List<String> segments = new ArrayList<>(parts.size());
    for (String part : parts) {
      if (part != null && !part.isEmpty()) {
        segments.add(part);
      }
    }
    return segments;
  }

  /** Templates a {@code /storage/v1/...} path; {@code start} indexes the segment after "v1". */
  private static String jsonApiTemplate(List<String> parts, int start) {
    int remaining = parts.size() - start;
    StringBuilder template = new StringBuilder("/storage/v1/b");
    if (remaining >= 2) {
      template.append("/{bucket}");
    }
    if (remaining >= 3) {
      String collection = parts.get(start + 2);
      template.append('/').append(collection);
      if ("o".equals(collection) && remaining >= 4) {
        template.append("/{object}");
        if (remaining >= 5) {
          String action = parts.get(start + 4);
          template.append('/').append(action);
          if ("rewriteTo".equals(action) || "copyTo".equals(action)) {
            template.append("/b/{bucket}/o/{object}");
          }
        }
      }
    }
    return template.toString();
  }

  static String name(String method, GenericUrl url) {
    List<String> parts = segments(url);
    String first = parts.isEmpty() ? "" : parts.get(0);

    return switch (first) {
      case "batch" -> PREFIX + "batch";
      case "upload" -> PREFIX + (url.getFirst("upload_id") != null
          ? "objects.insert.resumable"
          : "objects.insert");
      case "download" -> PREFIX + "objects.get.media";
      case "storage" -> PREFIX + jsonApiName(method, parts, 2, url);
      default -> PREFIX + xmlApiName(method, url);
    };
  }

  /** Names a {@code /storage/v1/...} request; {@code start} indexes the segment after "v1". */
  private static String jsonApiName(String method, List<String> parts, int start, GenericUrl url) {
    int remaining = parts.size() - start;
    // b
    if (remaining <= 1) {
      return "GET".equals(method) ? "buckets.list" : "buckets.insert";
    }
    // b/{bucket}
    if (remaining == 2) {
      return "buckets." + verb(method);
    }
    String collection = parts.get(start + 2);
    if (!"o".equals(collection)) {
      // b/{bucket}/iam, b/{bucket}/acl, ... : bucket sub-resources.
      return "buckets." + collection + "." + verb(method);
    }
    // b/{bucket}/o
    if (remaining == 3) {
      return "objects.list";
    }
    // b/{bucket}/o/{object}/{action}/...
    if (remaining > 4) {
      String action = parts.get(start + 4);
      switch (action) {
        case "rewriteTo":
          return "objects.rewrite";
        case "copyTo":
          return "objects.copy";
        case "compose":
          return "objects.compose";
        default:
          return "objects." + action;
      }
    }
    // b/{bucket}/o/{object}
    if ("GET".equals(method) && "media".equals(url.getFirst("alt"))) {
      return "objects.get.media";
    }
    return "objects." + verb(method);
  }

  private static String xmlApiName(String method, GenericUrl url) {
    if (url.getFirst("uploads") != null) {
      return "GET".equals(method) ? "xml.listMultipartUploads" : "xml.initiateMultipartUpload";
    }
    if (url.getFirst("uploadId") != null) {
      if (url.getFirst("partNumber") != null) {
        return "xml.uploadPart";
      }
      switch (method) {
        case "POST":
          return "xml.completeMultipartUpload";
        case "DELETE":
          return "xml.abortMultipartUpload";
        default:
          return "xml.listParts";
      }
    }
    return "xml." + method.toLowerCase();
  }

  private static String verb(String method) {
    switch (method) {
      case "GET":
        return "get";
      case "DELETE":
        return "delete";
      case "PATCH":
        return "patch";
      case "PUT":
        return "update";
      case "POST":
        return "insert";
      default:
        return method.toLowerCase();
    }
  }
}

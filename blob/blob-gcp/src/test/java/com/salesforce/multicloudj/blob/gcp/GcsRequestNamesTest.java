package com.salesforce.multicloudj.blob.gcp;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.google.api.client.http.GenericUrl;
import org.junit.jupiter.api.Test;

class GcsRequestNamesTest {

  private static final String[][] CASES = {
    {"GET", "/storage/v1/b/my-bucket/o/dir%2Fkey.txt", "storage.objects.get"},
    {"GET", "/storage/v1/b/my-bucket/o/key.txt?alt=media", "storage.objects.get.media"},
    {"DELETE", "/storage/v1/b/my-bucket/o/key.txt", "storage.objects.delete"},
    {"PATCH", "/storage/v1/b/my-bucket/o/key.txt", "storage.objects.patch"},
    {"PUT", "/storage/v1/b/my-bucket/o/key.txt", "storage.objects.update"},
    {"HEAD", "/storage/v1/b/my-bucket/o/key.txt", "storage.objects.head"},
    {"POST", "/storage/v1/b/my-bucket/o/key.txt/restore", "storage.objects.restore"},
    {"POST", "/storage/v1/b/my-bucket", "storage.buckets.insert"},
    {"GET", "/my-bucket/key.txt", "storage.xml.get"},
    {"GET", "/storage/v1/b/my-bucket/o?prefix=dir", "storage.objects.list"},
    {"POST", "/storage/v1/b/src/o/a.txt/rewriteTo/b/dst/o/b.txt", "storage.objects.rewrite"},
    {"POST", "/storage/v1/b/src/o/a.txt/copyTo/b/dst/o/b.txt", "storage.objects.copy"},
    {"POST", "/storage/v1/b/my-bucket/o/out.txt/compose", "storage.objects.compose"},
    {"POST", "/upload/storage/v1/b/my-bucket/o?uploadType=multipart", "storage.objects.insert"},
    {
      "PUT",
      "/upload/storage/v1/b/my-bucket/o?uploadType=resumable&upload_id=abc",
      "storage.objects.insert.resumable"
    },
    {"GET", "/download/storage/v1/b/my-bucket/o/key.txt?alt=media", "storage.objects.get.media"},
    {"POST", "/batch/storage/v1", "storage.batch"},
    // The SDK sends batch requests with a doubled slash.
    {"POST", "//batch/storage/v1", "storage.batch"},
    {"GET", "/storage/v1/b/my-bucket/o/key.txt/", "storage.objects.get"},
    {"GET", "/storage/v1/b?project=p", "storage.buckets.list"},
    {"POST", "/storage/v1/b?project=p", "storage.buckets.insert"},
    {"GET", "/storage/v1/b/my-bucket", "storage.buckets.get"},
    {"DELETE", "/storage/v1/b/my-bucket", "storage.buckets.delete"},
    {"GET", "/storage/v1/b/my-bucket/iam", "storage.buckets.iam.get"},
    {"POST", "/my-bucket/key.txt?uploads", "storage.xml.initiateMultipartUpload"},
    {"PUT", "/my-bucket/key.txt?uploadId=u1&partNumber=3", "storage.xml.uploadPart"},
    {"POST", "/my-bucket/key.txt?uploadId=u1", "storage.xml.completeMultipartUpload"},
    {"DELETE", "/my-bucket/key.txt?uploadId=u1", "storage.xml.abortMultipartUpload"},
    {"GET", "/my-bucket/key.txt?uploadId=u1", "storage.xml.listParts"},
    {"GET", "/my-bucket?uploads", "storage.xml.listMultipartUploads"},
  };

  private static final String[][] TEMPLATES = {
    {"/storage/v1/b/my-bucket/o/dir%2Fkey.txt", "/storage/v1/b/{bucket}/o/{object}"},
    {"/storage/v1/b/my-bucket/o?prefix=dir", "/storage/v1/b/{bucket}/o"},
    {
      "/storage/v1/b/src/o/a.txt/rewriteTo/b/dst/o/b.txt",
      "/storage/v1/b/{bucket}/o/{object}/rewriteTo/b/{bucket}/o/{object}"
    },
    {"/storage/v1/b/my-bucket/o/out.txt/compose", "/storage/v1/b/{bucket}/o/{object}/compose"},
    {"/upload/storage/v1/b/my-bucket/o?uploadType=multipart", "/upload/storage/v1/b/{bucket}/o"},
    {
      "/download/storage/v1/b/my-bucket/o/k?alt=media", "/download/storage/v1/b/{bucket}/o/{object}"
    },
    {"/batch/storage/v1", "/batch/storage/v1"},
    {"//batch/storage/v1", "/batch/storage/v1"},
    {"/storage/v1/b?project=p", "/storage/v1/b"},
    {"/storage/v1/b/my-bucket", "/storage/v1/b/{bucket}"},
    {"/storage/v1/b/my-bucket/iam", "/storage/v1/b/{bucket}/iam"},
    {"/my-bucket/key.txt?uploadId=u1&partNumber=3", "/{bucket}/{object}"},
    {"/my-bucket?uploads", "/{bucket}"},
  };

  @Test
  void templatesReplaceBucketAndObjectNamesWithPlaceholders() {
    for (String[] c : TEMPLATES) {
      GenericUrl url = new GenericUrl("https://storage.googleapis.com" + c[0]);

      assertEquals(c[1], GcsRequestNames.urlTemplate(url), c[0]);
    }
  }

  @Test
  void namesRequestsWithoutBucketOrObjectNames() {
    for (String[] c : CASES) {
      GenericUrl url = new GenericUrl("https://storage.googleapis.com" + c[1]);

      assertEquals(c[2], GcsRequestNames.name(c[0], url), c[0] + " " + c[1]);
    }
  }
}

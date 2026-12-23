# One storage layer for S3

Written December 23, 2026, on branch `ice/i5-one-storage-layer`. *Before* is staging at `51d85417e`.
*After* is the head of the branch.

Before this change, RePark had two S3 clients. Iceberg storage used the vendored
`iceberg-storage-opendal` crate, which used OpenDAL 0.55 and reqsign 0.16.5 and had its own credential
loader. The engine's data path in `crates/repark-core/src/object_store_s3.rs` used `object_store` 0.13.2
with an `aws-config` credential chain. Now both call one function, `build_s3_client` in the vendored
crate `iceberg-storage-object-store` (`vendor/iceberg-rust/crates/storage/object_store/`), and both get
credentials through one bridge, `AwsSdkCredentials`, from `aws-config`. The Glue and S3 Tables clients
also use `aws-config`. Local files and memory still use the io crate's own storages.

## 1. Design

| Piece | Where | What it does |
|---|---|---|
| `build_s3_client` | `src/client.rs` | Builds every `AmazonS3`: bucket, region, endpoint, path or virtual-host style, plain HTTP, credentials or anonymous, server-side encryption, and conditional put with `ETagMatch`. For Iceberg storage (`S3Transport::Storage`), it also sets the retry policy, an unsigned payload and one shared HTTP connection pool. The engine (`S3Transport::Engine`) keeps `object_store`'s defaults, as before |
| `AwsSdkCredentials` | `src/credentials.rs` | Turns an `aws-config` provider into an `object_store` credential provider. It refreshes a credential five minutes before it expires, rereads one without an expiry after fifteen minutes, and refuses a key id or token that cannot go in an HTTP header |
| `storage_provider` | `src/credentials.rs` | Picks the credential source from the properties: the static keys, else the `aws-config` default chain (or the parts of it that `s3.disable-config-load` and `s3.disable-ec2-metadata` leave), then `client.assume-role.arn` on top of either |
| `S3StorageFactory`, `S3Storage` | `src/storage.rs` | The Iceberg `Storage` on `object_store`. They read the same properties through `S3Config::try_from` |
| `S3Writer` | `src/writer.rs` | Buffers 5 MiB. A file that fits is sent as a single PUT. A second chunk starts a multipart upload, as OpenDAL did. A failed upload is never aborted |
| Raw requests | `src/raw.rs` | DELETE, the batched POST `?delete` and LIST are signed with `object_store`'s signer and sent on the shared pool. They are not sent through `object_store`'s own calls, because `object_store` deletes one key with a POST `?delete`, and its listing does not page the way OpenDAL's did |
| Errors | `src/failure.rs` | Renders each failure in the shape and with the texts that OpenDAL gave |

The glue and s3tables catalog crates default to `S3StorageFactory::new("s3a")` and `S3StorageFactory::new("s3")`.
`repark-iceberg` picks the factory by scheme in `catalog/location.rs`. The engine builds its client
in `build_amazon_s3_store` with `S3Transport::Engine`.

## 2. Inventory before and after

*Observed by* names the test that pins the row. *Probe* means the same 149 calls were run on both
builds against a recording S3 server on loopback (section 6). *Stand-in* means the recording of
section 3. *Source* means it was read in the code, because only AWS could show it.

### 2.1 Properties

| Property | Before | After | Observed by |
|---|---|---|---|
| `s3.endpoint` | Endpoint. A value without a scheme gets `https://`. The user and password in it were kept, and the URL in an error showed the user | The same, without the user and password | `the_endpoint_forms_reach_the_bucket_path`; probe rows `endpoint without a scheme` and every `[1]` row |
| `s3.region`, `client.region` | Signing region; `s3.region` first | The same | `a_session_token_and_the_region_reach_every_request` |
| no region property | `AWS_REGION`, then the profile, else an error at the first call | The same, and `AWS_DEFAULT_REGION` as well | `properties.rs`; source `configured_region` |
| `s3.access-key-id`, `s3.secret-access-key` | Static keys, used before any other source | The same | every wire test |
| `s3.session-token` | Sent as `x-amz-security-token` on every request | The same | `a_session_token_and_the_region_reach_every_request` |
| `s3.path-style-access` | `true` gives `endpoint/bucket/key`. `false` gives `bucket.endpoint/key` | The same | `the_endpoint_forms_reach_the_bucket_path`; probe `path-style false` |
| `s3.sse.type` `s3` | `x-amz-server-side-encryption: AES256` on PUT and CreateMultipartUpload, and also on UploadPart and CompleteMultipartUpload | Only on PUT and CreateMultipartUpload | `server_side_encryption_sends_the_headers_of_its_type`; probe `sse s3` |
| `s3.sse.type` `kms`, with or without `s3.sse.key` | `aws:kms` and the key id, on the same requests as above | The same, only on PUT and CreateMultipartUpload | as above; probe `sse kms`, `sse KMS in capitals` |
| `s3.sse.type` `custom` with `s3.sse.key` | The three SSE-C headers on GET, HEAD, PUT, CreateMultipartUpload, UploadPart and Complete. The MD5 header was sent only when `s3.sse.md5` was set | The MD5 header is always sent, computed from the key. CompleteMultipartUpload gets no SSE-C header | probe `sse custom without md5` |
| `s3.sse.md5` that is not the key's MD5 | Sent as given; S3 would refuse the request | Refused when the file is opened, `DataInvalid`: `s3.sse.md5 is not the MD5 digest of s3.sse.key` | probe `sse custom with key and md5` |
| `s3.allow-anonymous` | Unsigned requests when no credential is found | The same. Without it, no credential is `PermissionDenied`: `no valid credential found and anonymous access is not allowed` | `anonymous_access_is_unsigned_only_when_allowed` |
| `s3.disable-config-load` | No environment, profile or web identity | The same, and no ECS container credentials | source `base_chain` |
| `s3.disable-ec2-metadata` | No IMDS | The same | source `base_chain` |
| `client.assume-role.arn`, `.external-id`, `.session-name` | STS AssumeRole with the base credential. The session name defaulted to `reqsign` | The same, also with the default session name `reqsign` | `an_assumed_role_is_asked_for_with_the_static_keys_and_signs_every_request` |
| `client.list-stat-concurrency` | HEADs of zero-size list entries, at most 16 at a time by default | The same | `list_and_delete_prefix_page_through_more_than_a_thousand_keys` |
| `AWS_ENDPOINT_URL` | Not read by the storage | Read as the endpoint when `s3.endpoint` is absent and config loading is on, as the AWS clients do | source `S3Storage::endpoint` |

No property was dropped.

### 2.2 Credential sources

| Source | Before (reqsign 0.16.5) | After (`aws-config` 1.13.0) | Observed by |
|---|---|---|---|
| Static keys in the properties | yes, first | yes, first | wire tests |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | yes | yes | stand-in (the offline environment) |
| Profile files with static keys | yes | yes | source |
| Profile `role_arn` with `source_profile`, `credential_process` and SSO | no | yes | source |
| Web identity (`AWS_ROLE_ARN`, `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_SESSION_NAME`) | GET to the global endpoint `sts.amazonaws.com` (regional only with `AWS_STS_REGIONAL_ENDPOINTS=regional`), with the token in the query | POST to the regional STS endpoint, with the token in the form body. `AWS_ENDPOINT_URL_STS` is honoured | `a_web_identity_role_from_the_environment_signs_every_request`; source `reqsign` `credential.rs:188-255` |
| ECS container credentials | no (the reqsign comment names it, the code does not load it) | yes | source |
| EC2 instance metadata, IMDSv2 | yes | yes | source |
| A custom credential loader in code | `CustomAwsCredentialLoader` | Removed: no caller in RePark | source |

Every source that worked before still works. The order is the environment, the profile, web identity,
ECS and IMDS, as before with ECS added. A process finds the credential it found before, unless its
profile holds a role, `credential_process` or SSO, which reqsign did not read and which now comes
before web identity and IMDS.

### 2.3 Requests

| Operation | Before | After | Observed by |
|---|---|---|---|
| exists, metadata | HEAD; a key ending in `/` is a LIST with `max-keys=1` | the same | `stat_read_and_ranged_reads_send_one_request_each` |
| read | one GET | the same | as above |
| reader, ranged read | one ranged GET for each range; an empty range sends nothing | the same | as above |
| range past the end | the bytes there are, or a short-read error | the same | as above |
| absent file | `NotFound` | the same | probe `HEAD, 404` |
| dropped reader | no further request | the same | `operations.rs` |
| write | one PUT | the same | `a_writer_sends_one_put_until_a_second_chunk_starts_a_multipart_upload` |
| write_new (no replace) | PUT with `If-None-Match: *`; 412 is `PreconditionFailed` `Cannot create … file already exists` | the same | `write_new_refuses_a_present_file_and_a_lost_reply_meets_its_own_put` |
| writer, one chunk up to 5 MiB | one PUT | the same | `a_writer_sends_one_put_until_a_second_chunk_starts_a_multipart_upload` |
| writer, two chunks | CreateMultipartUpload `?uploads`, UploadPart for each part, Complete | the same; CreateMultipartUpload is `?uploads=` and Complete has no `content-type` | as above |
| failed multipart upload | never aborted | never aborted | `a_conflict_answer_is_retried_and_a_failed_upload_is_never_aborted` |
| delete | one DELETE | the same | `operations.rs` |
| list | LIST pages of 1,000 with `continuation-token`; HEAD for each zero-size entry | the same | `list_and_delete_prefix_page_through_more_than_a_thousand_keys` |
| delete_prefix | LIST `max-keys=1`, then LIST pages, with a POST `?delete` for each 1,000 keys and a DELETE for a single key | the same | as above |
| a location with `.` or `..` segments | refused with no request | the same | `locations_keep_their_spelling_and_a_dot_segment_sends_nothing` |
| a key with `! * ' ( )` | sent raw | percent-encoded, as AWS SDKs send them; S3 decodes both forms to the same key | probe; source |

### 2.4 Errors

Kinds and texts are the same, with one exception each:

- The URL in an error has no user or password. Before, the user stayed and the password was replaced
  with `REDACTED`.
- An error answer lists no response headers: `headers: {}`. The stand-in recording masks them anyway.
- A writer whose endpoint is not a valid URL fails when it is opened, not at its second write.
- The OpenDAL warning `writer has not been closed or aborted, must be a bug`, logged after a refused
  write, is gone.

Observed by `refusals_keep_the_kind_and_text_opendal_gave` and the probe rows `GET refused`,
`GET, 404 NoSuchBucket`, `HEAD refused`, `PUT refused`, `PUT, 412`, `DELETE refused` and `LIST refused`.

### 2.5 Retries and timeouts

| Answer | Before | After | Observed by |
|---|---|---|---|
| 500, 502, 503, 504, 429, a broken connection | up to 3 retries after 1, 2 and 4 s | up to 3 retries. The first wait is 1 s, each later one is random between 1 s and twice the one before, so the total is at most what it was | `throttling_server_errors_and_broken_connections_are_retried_three_times` |
| 409, 499 | up to 3 retries after 1, 2 and 4 s | the same | `a_conflict_answer_is_retried_and_a_failed_upload_is_never_aborted` |
| a PUT that reached S3 and lost its reply | sent again; `write_new` then meets its own file, and the commit succeeds | the same | `lost_reply_test.rs`; `write_new_refuses_a_present_file_and_a_lost_reply_meets_its_own_put` |
| no answer | no timeout of the storage's own | the same | probe `GET, no answer for 3 s once` |
| the retry notice | WARN `retrying a storage operation` | INFO from `object_store::client::retry` for GET, HEAD and PUT; WARN `retrying a storage operation` for LIST, DELETE and 409 | probe |

A commit's metadata write is one `write_new`. It is sent once, and a second time only when its reply
was lost, as before.

### 2.6 Wrappers

`counting_storage`, `NoOverwriteStorage` and the encryption guard wrap the factory and did not change.
Their tests pass (`cargo nextest run -p repark-iceberg`: 1,287 passed).

### 2.7 The engine's data path

`build_amazon_s3_store` keeps its endpoint, path-style and plain-HTTP rules and calls `build_s3_client`
with `S3Transport::Engine`, so it keeps `object_store`'s default retries and connection pool. The
credential now goes through `AwsSdkCredentials` instead of RePark's own adapter. That adapter asked
the chain for a credential on each request. `AwsSdkCredentials` keeps it until five minutes before it
expires.

## 3. Requests and IAM actions per statement on the stand-ins

Pending.

## 4. Speed

Pending.

## 5. Secrets

Pending.

## 6. Other checks

Pending.

## 7. What left

Pending.

## 8. What only AWS can prove

The stand-in and the wire tests run on loopback over plain HTTP. They check what is sent, not what S3,
STS or IAM do with it. These rows need an AWS run:

| What | Why only AWS shows it |
|---|---|
| S3 accepts the signatures | `object_store`'s SigV4 signer replaced reqsign's, with `UNSIGNED-PAYLOAD` as before. The stand-in only checks that a signature is present |
| HTTPS to S3 and STS | The TLS features are those of staging, with the bundled and the system roots. Every local run is plain HTTP |
| SSE-S3 and SSE-KMS on a multipart upload | The encryption headers now go on CreateMultipartUpload only, not on UploadPart and Complete. S3 takes the encryption of a multipart object from CreateMultipartUpload; that the object ends up encrypted with the same key needs S3 |
| SSE-C | The key's MD5 is now always sent. S3 asks for it, so a table that set no `s3.sse.md5` may have failed before and work now |
| Web identity, as on EKS | STS is now called at the regional endpoint with a POST, not at `sts.amazonaws.com` with a GET. A network that reaches only the global endpoint would fail. The IAM action, `sts:AssumeRoleWithWebIdentity`, is the same |
| `client.assume-role.arn` | The same: regional STS, `sts:AssumeRole`, the session name `reqsign` |
| ECS task roles, SSO, `credential_process` and profile roles | New sources that need those hosts |
| IMDSv2 on EC2 | Now `aws-config`'s client |
| `If-None-Match: *` on a general purpose bucket and on a table bucket | The request is the same as before. Only S3 shows the 412 for a present key on both |
| Keys with `! * ' ( )` | They are now percent-encoded. S3 decodes both forms to the same key; the stand-in decodes them too |
| Throttling | The number of retries is the same; the waits are now random and at most as long. How S3 throttles needs S3 |
| Error bodies | Parsed as before. Only S3 gives its real bodies and request ids |
| The IAM actions of each statement | Section 3 counts the requests on the stand-ins. A policy that allows exactly those actions needs IAM |

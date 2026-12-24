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
with `S3Transport::Engine`, so it keeps `object_store`'s default retries and connection pool. A user and
password in `fs.s3a.endpoint` are now dropped, as the Iceberg storage drops them: before, the engine's
requests went to the URL with them, and `object_store` put that URL, password included, in its error
texts (section 5). The
credential now goes through `AwsSdkCredentials` instead of RePark's own adapter. That adapter asked
the chain for a credential on each request. `AwsSdkCredentials` keeps it until five minutes before it
expires.

### 2.8 A statement that hung before

On staging, a statement that keeps many S3 files open at once on one bucket never finishes. The
staging storage put OpenDAL's `ConcurrentLimitLayer::new(64)` on each operator (`OPERATOR_CONCURRENT_LIMIT`
in the removed `src/lib.rs`), and OpenDAL holds a permit for as long as a reader or writer is open,
not only while a request is in flight. When all the permits are held by files that close only after
more files open, nothing moves. The new storage takes a permit for each request attempt only.

Measured on the Glue stand-in with the release wheels, `INSERT INTO t SELECT id FROM range(0, n)`
into a table `PARTITIONED BY (bucket(k, id))`, with a limit of 40 to 120 s:

| k | n | Before | After |
|---:|---:|---|---|
| 64, 65, 72, 80, 96, 128, 144, 160 | 10,000,000 | finishes in 0.2 to 0.3 s | finishes |
| 192 | 200,000 and 10,000,000 | no answer | finishes in 0.3 s |
| 256 | 2,000 and 10,000,000 | no answer | finishes in 0.3 s |

The copy-on-write `UPDATE` of section 4's workload, on 128 partitions of four files each, also gets
no answer before, after 1,492 reads; after, it finishes. The answers that both builds give are the
same. `two_hundred_writers_and_readers_open_at_once_all_finish` keeps 200 writers and then 200
readers of one storage open at once.

## 3. Requests and IAM actions per statement on the stand-ins

The recording runs the statements of `python/repark/tests/iceberg/test_catalog_requests_1.py`, after two
tables are seeded, through one session on each stand-in (`python/repark/tests/iceberg/_stand_in.py`).
For each storage request it notes the method, the key with ids masked, the query names, and the
`If-*`, `Range`, `x-amz-server-side-*` and `x-amz-security-token` headers. *Before* is a release
wheel of `51d85417e`, *after* a release wheel of `ab9d2f35f`, both built with
`maturin build --release --locked`. The recording of `51d85417e` is the same as that of the CI wheel
of `8b7289afb`, recorded earlier.

Every storage request of every statement is the same before and after, on both stand-ins, with the
same headers. So the actions of each statement are the same, with the same counts. Neither stand-in
saw a request it does not model, and no client fell back to the default endpoint.

| Statement | Glue: storage requests before, after | Glue: actions | S3 Tables: storage requests before, after | S3 Tables: actions |
|---|---|---|---|---|
| session start | 0, 0 | glue:GetDatabases 1 | 0, 0 | s3tables:ListNamespaces 1 |
| seed CREATE c.own.t | 3, 3 | glue:CreateTable 1, glue:GetDatabase 1, glue:GetTable 1, s3:GetObject 1, s3:PutObject 2 | 1, 1 | s3:PutObject 1, s3tables:CreateTable 1, s3tables:GetNamespace 1, s3tables:GetTable 2, s3tables:UpdateTableMetadataLocation 1 |
| seed INSERT c.own.t | 4, 4 | glue:GetTable 3, glue:UpdateTable 1, s3:PutObject 4 | 4, 4 | s3:PutObject 4, s3tables:GetTable 3, s3tables:UpdateTableMetadataLocation 1 |
| seed CREATE c.other.t | 3, 3 | glue:CreateTable 1, glue:GetDatabase 1, glue:GetTable 1, s3:GetObject 1, s3:PutObject 2 | 1, 1 | s3:PutObject 1, s3tables:CreateTable 1, s3tables:GetNamespace 1, s3tables:GetTable 2, s3tables:UpdateTableMetadataLocation 1 |
| seed INSERT c.other.t | 4, 4 | glue:GetTable 3, glue:UpdateTable 1, s3:PutObject 4 | 4, 4 | s3:PutObject 4, s3tables:GetTable 3, s3tables:UpdateTableMetadataLocation 1 |
| SELECT | 4, 4 | glue:GetTable 1, s3:GetObject 4 | 4, 4 | s3:GetObject 4, s3tables:GetTable 1 |
| join | 5, 5 | glue:GetTable 2, s3:GetObject 5 | 5, 5 | s3:GetObject 5, s3tables:GetTable 2 |
| tableExists | 0, 0 | glue:GetTable 1 | 0, 0 | s3tables:GetTable 1 |
| tableExists of an absent table | 0, 0 | glue:GetTable 1 | 0, 0 | s3tables:GetTable 1 |
| CREATE TABLE | 3, 3 | glue:CreateTable 1, glue:GetDatabase 1, glue:GetTable 1, s3:GetObject 1, s3:PutObject 2 | 1, 1 | s3:PutObject 1, s3tables:CreateTable 1, s3tables:GetNamespace 1, s3tables:GetTable 2, s3tables:UpdateTableMetadataLocation 1 |
| INSERT | 4, 4 | glue:GetTable 3, glue:UpdateTable 1, s3:PutObject 4 | 4, 4 | s3:PutObject 4, s3tables:GetTable 3, s3tables:UpdateTableMetadataLocation 1 |
| UPDATE | 17, 17 | glue:GetTable 3, glue:UpdateTable 1, s3:GetObject 12, s3:PutObject 5 | 17, 17 | s3:GetObject 12, s3:PutObject 5, s3tables:GetTable 3, s3tables:UpdateTableMetadataLocation 1 |
| DELETE | 21, 21 | glue:GetTable 3, glue:UpdateTable 1, s3:GetObject 16, s3:PutObject 5 | 21, 21 | s3:GetObject 16, s3:PutObject 5, s3tables:GetTable 3, s3tables:UpdateTableMetadataLocation 1 |
| MERGE | 27, 27 | glue:GetTable 4, glue:UpdateTable 1, s3:GetObject 22, s3:PutObject 5 | 27, 27 | s3:GetObject 22, s3:PutObject 5, s3tables:GetTable 4, s3tables:UpdateTableMetadataLocation 1 |
| INSERT OVERWRITE | 12, 12 | glue:GetTable 4, glue:UpdateTable 1, s3:GetObject 7, s3:PutObject 5 | 12, 12 | s3:GetObject 7, s3:PutObject 5, s3tables:GetTable 4, s3tables:UpdateTableMetadataLocation 1 |
| ALTER TABLE ADD COLUMN | 1, 1 | glue:GetTable 3, glue:UpdateTable 1, s3:PutObject 1 | 1, 1 | s3:PutObject 1, s3tables:GetTable 3, s3tables:UpdateTableMetadataLocation 1 |
| writeTo create | 8, 8 | glue:CreateTable 1, glue:GetDatabase 1, glue:GetTable 3, s3:GetObject 2, s3:ListObjectsV2 1, s3:PutObject 5 | 7, 7 | s3:GetObject 1, s3:ListObjectsV2 1, s3:PutObject 5, s3tables:CreateTable 1, s3tables:GetNamespace 1, s3tables:GetTable 6, s3tables:UpdateTableMetadataLocation 2 |
| writeTo append | 8, 8 | glue:GetTable 5, glue:UpdateTable 1, s3:GetObject 4, s3:PutObject 4 | 8, 8 | s3:GetObject 4, s3:PutObject 4, s3tables:GetTable 5, s3tables:UpdateTableMetadataLocation 1 |
| CTAS | 13, 13 | glue:CreateTable 1, glue:GetDatabase 1, glue:GetTable 2, s3:GetObject 6, s3:ListObjectsV2 1, s3:PutObject 6 | 12, 12 | s3:GetObject 5, s3:ListObjectsV2 1, s3:PutObject 6, s3tables:CreateTable 1, s3tables:GetNamespace 1, s3tables:GetTable 5, s3tables:UpdateTableMetadataLocation 2 |
| DROP TABLE | 0, 0 | glue:DeleteTable 1, glue:GetTable 1 | 0, 0 | s3tables:DeleteTable 1, s3tables:GetTable 1 |

Actions over all statements, before and after: Glue `glue:CreateTable`, `DeleteTable`, `GetDatabase`,
`GetDatabases`, `GetTable`, `UpdateTable`, `s3:GetObject`, `s3:ListBucket` (ListObjectsV2) and
`s3:PutObject`; S3 Tables `s3tables:CreateTable`, `DeleteTable`, `GetNamespace`, `GetTable`,
`ListNamespaces`, `UpdateTableMetadataLocation`, and the same three `s3:` actions on the table bucket.
No statement lists more, asks for attributes, starts a multipart upload where a single PUT was sent,
or aborts one. The recording is the same again, request for request, on both stand-ins, between the
CI wheels of staging `8ca0c99ef` and of the head `6fcdf4a26`.

Over the whole Iceberg matrix, the stand-in counted each storage request by operation, cell by
cell: one session for each stand-in runs every cell that applies to it (930 of 983). *Before* is the
CI wheel of staging `8ca0c99ef`, *after* the CI wheel of the head `6fcdf4a26`. Every cell sent the
same requests of each kind before and after, on both stand-ins:

| Operation | Glue before | Glue after | S3 Tables before | S3 Tables after |
|---|---:|---:|---:|---:|
| GET | 9,813 | 9,813 | 8,721 | 8,721 |
| ranged GET | 7,702 | 7,702 | 7,576 | 7,576 |
| HEAD | 12 | 12 | 12 | 12 |
| PUT | 10,449 | 10,449 | 9,505 | 9,505 |
| CreateMultipartUpload, UploadPart, Complete, Abort | 0 | 0 | 0 | 0 |
| DELETE | 60 | 60 | 58 | 58 |
| POST `?delete` | 0 | 0 | 0 | 0 |
| LIST (ListObjectsV2) | 59 | 59 | 49 | 49 |
| cells whose counts differ | | 0 | | 0 |

The same count between the release wheel of `51d85417e` and the CI wheel of `e479af4be` was also
the same in every cell. Between the two staging commits one cell changed, `LC-CREATED`, which #1689
lets read its table: 4 more GET and 2 more ranged GET on each stand-in.

The facade tests that read `python/repark/tests/parity/stand_in_assumptions.json`, and the stand-in
request and finding tests, give the same result on both release wheels: 118 passed, 3 skipped (the
real-AWS cells), 1 expected failure (`SVC-OTHER-SESSION-NAMESPACE`).

## 4. Speed

Release wheels only: `maturin build --release --locked` of `51d85417e` (before) and of the branch at
`ab9d2f35f` (after), with one Cargo target directory. Both were measured on one shared host with 64
processors, in Python 3.12. The engine ran on processors 0 to 15 (`taskset`), the S3 stand-in in a process of
its own on 48 to 63. *Load* is the one-minute load average of the host when each figure was taken.
Other work on the host kept it between 9 and 51, so the tables give CPU time beside wall time. CPU
time is user time of the engine's process. It does not depend on the load as much, and the stand-in's
CPU time is not in it. The driver and its stand-in are scratch scripts, not part of this change.

Both wheels sent the same requests in every run, and gave the same answers. The sums of the
`DOUBLE` column differ in the last two digits from run to run in both wheels, because parallel sums
add in a different order.

### 4.1 Five rounds

Five rounds. Each round runs every workload on both wheels, and the order of the wheels changes from
one round to the next. The figure is the median of the five round medians.

Planning, the cells of `python/repark-parity/bench/icescan/plan_cells.py` on beds from
`gen_manifests.py` with 1,000 and 10,000 manifests, locally and copied into the stand-in's bucket.
Each cell loads the table by its path and runs once, then five times; a round's figure is the median
of the five:

| Where | Manifests | Cell | Before ms | After ms | Change | Rounds before, lowest–highest | Rounds after, lowest–highest | CPU ms before, after | Requests | Load |
|---|---:|---|---:|---:|---:|---|---|---|---:|---|
| local | 1,000 | `count_all` | 32.3 | 32.3 | +0.0 % | 29.1–34.3 | 27.7–34.6 | 90, 95 | 0 | 21–50 |
| local | 1,000 | `prune_files` | 30.7 | 30.7 | +0.0 % | 29.0–34.2 | 28.4–33.7 | 100, 93 | 0 | 21–50 |
| local | 1,000 | `prune_manifests` | 6.7 | 6.0 | -10.4 % | 5.3–9.6 | 5.3–7.7 | 7, 6 | 0 | 21–50 |
| local | 10,000 | `count_all` | 217.8 | 225.6 | +3.6 % | 207.1–232.3 | 208.0–250.9 | 936, 920 | 0 | 22–49 |
| local | 10,000 | `prune_files` | 170.1 | 177.2 | +4.2 % | 162.1–191.8 | 153.7–194.1 | 878, 878 | 0 | 22–49 |
| local | 10,000 | `prune_manifests` | 13.1 | 13.2 | +0.8 % | 12.4–14.1 | 12.2–13.6 | 14, 13 | 0 | 22–49 |
| stand-in | 1,000 | `count_all` | 391.5 | 383.0 | -2.2 % | 331.0–402.0 | 360.0–399.5 | 197, 197 | 1,007 | 21–50 |
| stand-in | 1,000 | `prune_files` | 364.5 | 370.7 | +1.7 % | 331.1–384.0 | 330.2–394.4 | 198, 195 | 1,007 | 22–49 |
| stand-in | 1,000 | `prune_manifests` | 12.3 | 12.3 | +0.0 % | 10.0–13.5 | 11.5–13.6 | 10, 11 | 7 | 22–49 |
| stand-in | 10,000 | `count_all` | 3040.4 | 3500.5 | +15.1 % | 2,834.9–3,673.5 | 2,846.8–3,584.0 | 1,861, 1,861 | 10,007 | 23–46 |
| stand-in | 10,000 | `prune_files` | 2777.0 | 2991.0 | +7.7 % | 2,752.0–3,677.6 | 2,787.3–4,028.0 | 1,863, 1,869 | 10,007 | 27–45 |
| stand-in | 10,000 | `prune_manifests` | 21.2 | 20.9 | -1.4 % | 18.5–21.7 | 16.3–26.6 | 18, 18 | 7 | 27–45 |

A table `PARTITIONED BY (bucket(64, id))`: CREATE, three INSERT statements of 4 M rows, one of 20 M rows, a
scan of its 256 files, a copy-on-write UPDATE of a tenth of the rows, a MERGE of 4 M rows, and a
query that checks the answer. *Local* is a Hadoop catalog on disk. *Stand-in* is the Glue stand-in.
The stand-in does not model multipart uploads, so the workload keeps every file under 5 MiB.
Multipart uploads are in the wire tests.

| Where | Statement | Before ms | After ms | Change | Rounds before, lowest–highest | Rounds after, lowest–highest | CPU ms before, after | Requests | Load |
|---|---|---:|---:|---:|---|---|---|---:|---|
| local | CREATE TABLE | 3 | 3 | +3.4 % | 2–194 | 2–75 | 25, 6 | 0 | 27–45 |
| local | INSERT 4 M rows | 324 | 762 | +135.3 % | 309–1,156 | 256–981 | 1,802, 1,814 | 0 | 29–45 |
| local | INSERT 4 M rows | 274 | 660 | +141.1 % | 242–878 | 233–668 | 1,798, 1,766 | 0 | 29–45 |
| local | INSERT 4 M rows | 269 | 688 | +155.6 % | 256–664 | 241–1,665 | 1,816, 1,780 | 0 | 29–45 |
| local | INSERT 20 M rows | 2,759 | 3,175 | +15.1 % | 1,020–3,037 | 995–3,450 | 9,369, 9,065 | 0 | 29–45 |
| local | scan of 256 files | 213 | 228 | +7.1 % | 193–253 | 220–249 | 1,989, 1,845 | 0 | 29–45 |
| local | UPDATE | 6,142 | 6,370 | +3.7 % | 2,427–6,935 | 3,030–6,997 | 19,125, 18,761 | 0 | 29–46 |
| local | MERGE | 9,015 | 10,788 | +19.7 % | 8,797–13,403 | 7,673–14,835 | 29,706, 29,004 | 0 | 32–48 |
| local | answer query | 327 | 334 | +2.1 % | 306–378 | 294–368 | 2,360, 2,295 | 0 | 32–48 |
| stand-in | CREATE TABLE | 106 | 84 | -20.8 % | 102–112 | 69–150 | 1,034, 807 | 3 | 32–48 |
| stand-in | INSERT 4 M rows | 263 | 273 | +3.6 % | 261–279 | 266–342 | 1,710, 1,789 | 67 | 32–48 |
| stand-in | INSERT 4 M rows | 228 | 234 | +2.7 % | 202–251 | 210–275 | 1,675, 1,747 | 70 | 33–48 |
| stand-in | INSERT 4 M rows | 218 | 230 | +5.4 % | 197–233 | 212–237 | 1,676, 1,693 | 71 | 33–48 |
| stand-in | INSERT 20 M rows | 996 | 1,022 | +2.7 % | 942–1,056 | 944–1,134 | 9,153, 9,013 | 72 | 33–48 |
| stand-in | scan of 256 files | 432 | 494 | +14.5 % | 419–524 | 443–545 | 1,991, 1,973 | 517 | 33–48 |
| stand-in | UPDATE | 3,084 | 2,985 | -3.2 % | 2,878–3,305 | 2,827–3,714 | 16,346, 16,544 | 1,110 | 33–50 |
| stand-in | MERGE | 5,916 | 6,512 | +10.1 % | 5,566–8,573 | 5,270–8,204 | 29,070, 28,913 | 476 | 32–51 |
| stand-in | answer query | 610 | 586 | -4.0 % | 524–681 | 567–626 | 2,267, 2,160 | 131 | 32–51 |

The cold first statement, measured in a new process for each run: building the session, then reading
a table of 1,000 manifests by its path and counting it:

| Where | Runs | Session ms before, after | First statement ms before, after | Change | First statement before, lowest–highest | after, lowest–highest | Whole process ms before, after | Requests | Load |
|---|---:|---|---|---:|---|---|---|---:|---|
| local | 15 and 15 | 152, 151 | 124, 122 | -1.6 % | 111–142 | 112–148 | 280, 272 | 0 | 32–51 |
| stand-in | 15 and 15 | 148, 150 | 495, 486 | -1.8 % | 426–682 | 438–682 | 687, 679 | 1,007 | 30–51 |

The local rows run code that this change does not touch: local tables use the io crate's file storage,
before and after. Their wall time still moves by up to +156 %, while their CPU time stays within a few
percent. The rounds of each wheel fall into two groups: an INSERT of 4 M rows took about 300 ms in
some rounds and 650 to 1,150 ms in others, on both wheels, and the median of five lands in either.
At this load, a difference between two medians of five rounds is not the cost of the change.

Four rows that reach S3 are more than 5 % slower at the median of the five rounds: planning on 10,000
manifests in the stand-in, `count_all` +15.1 % and `prune_files` +7.7 %; the scan of 256 files
+14.5 %; and the MERGE +10.1 %. The third INSERT of 4 M rows is +5.4 %. In each of these rows the
rounds of one wheel overlap the rounds of the other.

### 4.2 Pairs

So the measurements that go through S3 were taken again in pairs. A pair is one run on each wheel,
one straight after the other, in the order before, after, then after, before for the next pair. The
change is the median of the ratios after / before over the pairs. The ratios are listed from lowest
to highest.

| Workload | Pairs | Before median ms | After median ms | Median of after/before | Ratios, lowest to highest | CPU user ms before, after | Load |
|---|---:|---:|---:|---:|---|---|---|
| plan, 10,000 manifests, `count_all` | 10 | 3188 | 3336 | -1.5 % | -16, -13, -12, -12, -2, -1, +4, +8, +16, +17 | 1993, 1873 | 9–33 |
| plan, 10,000 manifests, `prune_files` | 10 | 3135 | 3097 | -2.4 % | -20, -17, -10, -6, -4, -1, +0, +4, +19, +39 | 1911, 1767 | 9–34 |
| stand-in DML, `create` | 6 | 93 | 108 | +26.1 % | -5, -0, +2, +51, +56, +80 | 783, 1018 | 33–41 |
| stand-in DML, `insert_1` | 6 | 262 | 263 | +2.7 % | -5, -3, +1, +4, +7, +10 | 1942, 1806 | 33–41 |
| stand-in DML, `insert_2` | 6 | 225 | 232 | +6.1 % | -5, -4, +6, +6, +10, +11 | 1682, 1784 | 33–41 |
| stand-in DML, `insert_3` | 6 | 220 | 222 | +3.9 % | -4, +0, +1, +7, +16, +29 | 1765, 1803 | 33–41 |
| stand-in DML, `insert_big` | 6 | 1039 | 979 | +0.3 % | -10, -9, -6, +6, +6, +12 | 9076, 9042 | 33–41 |
| stand-in DML, `scan` | 6 | 452 | 438 | -3.0 % | -9, -7, -5, -1, +0, +9 | 1968, 1964 | 33–41 |
| stand-in DML, `update` | 6 | 2965 | 3012 | -1.4 % | -7, -4, -2, -1, +2, +4 | 17092, 16526 | 33–42 |
| stand-in DML, `merge` | 6 | 5773 | 5726 | +1.3 % | -35, -12, -2, +5, +8, +15 | 30325, 29988 | 32–41 |
| stand-in DML, `answer` | 6 | 512 | 542 | +9.5 % | -19, -13, +4, +15, +18, +22 | 2176, 2232 | 33–41 |
| stand-in DML, `files` | 6 | 10 | 10 | -0.0 % | -10, -2, -1, +1, +86, +253 | 9, 8 | 33–41 |

The short statements again, in 16 pairs of a workload without the 20 M row INSERT, at a load of 19 to 21:

| Workload | Pairs | Before median ms | After median ms | Median of after/before | Ratios, lowest to highest | CPU user ms before, after | Load |
|---|---:|---:|---:|---:|---|---|---|
| stand-in DML, `create` | 16 | 106 | 102 | -5.5 % | -44, -37, -36, -34, -25, -20, -16, -6, -5, -2, -0, +0, +3, +3, +54, +57 | 1038, 924 | 19–21 |
| stand-in DML, `insert_1` | 16 | 257 | 265 | +2.9 % | -9, -6, -2, -1, -1, -0, +2, +3, +3, +5, +5, +7, +9, +13, +15, +15 | 1719, 1792 | 19–21 |
| stand-in DML, `insert_2` | 16 | 217 | 219 | +1.6 % | -13, -10, -7, -3, -0, +0, +0, +1, +2, +3, +3, +3, +4, +6, +7, +12 | 1746, 1702 | 19–21 |
| stand-in DML, `insert_3` | 16 | 216 | 221 | +1.6 % | -16, -9, -5, -4, -3, -0, +0, +1, +2, +2, +2, +5, +6, +6, +8, +12 | 1716, 1725 | 19–21 |
| stand-in DML, `answer` | 16 | 248 | 249 | +0.2 % | -7, -5, -4, -4, -3, -3, -2, -0, +1, +1, +1, +4, +4, +6, +8, +19 | 930, 919 | 19–21 |

In the first set of pairs, three statements are more than 5 % slower at the median: CREATE TABLE
+26.1 %, the second INSERT +6.1 % and the answer query +9.5 %. In the second set, with 16 pairs at a
lower load, they are −5.5 %, +1.6 % and +0.2 %. With the second set for those three, every workload
that reaches S3 is within 5 % at the median of its pairs, and its CPU time is the same or lower. The
five-round medians of section 4.1 and the first set of pairs are kept above as they came out. The
INSERT of 20 M rows, the UPDATE and the MERGE took 1 to 6 s on the stand-in.

## 5. Secrets

Four values were planted: an access key id, a secret key, a session token, and a password in the
endpoint URL (`http://user:password@host`). They are made up and reach no service.

**Wire test.** `planted_credentials_reach_no_error_and_no_log_line_at_any_level` in
`tests/s3_wire/secrets.rs` gives the four values to an Iceberg storage and to an engine client
(`S3Transport::Engine`). It captures every `tracing` event and `log` record at every level, from
every crate, while nine requests fail with refusals, throttling, broken connections, a 412, a failed
UploadPart and an unreachable endpoint, and while the engine client writes, reads and misses an
object. It renders each error with `Display`, `Debug` and its sources. None of the four values
appears. Before `ea2c50142`, the test failed on the engine client: the endpoint's user and password
went into `object_store`'s error text and into `hyper_util`'s connection-pool lines. Now
`build_s3_client` drops them for every transport (section 2.7).

**Whole stack.** A release wheel of each build, `REPARK_LOG=trace`, one process for each stand-in.
The values were in the session settings (`fs.s3a.access.key`, `secret.key`, `session.token`, the
endpoint with the password), in the catalog properties (`aws_*` and `s3.*`), and in
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`. The process ran the 20 statements
of section 3 and seven more: a missing table, a read and a write that storage refuses, a path load of
an absent table, an engine write and two engine reads, and a CREATE on an unreachable endpoint. Six
of them fail, as they should.

| | Glue: before | `ab9d2f35f` | head | S3 Tables: before | `ab9d2f35f` | head |
|---|---:|---:|---:|---:|---:|---:|
| log lines | 7,801 | 7,762 | 7,768 | 9,114 | 9,075 | 9,081 |
| errors raised, with their tracebacks | 6 | 6 | 6 | 6 | 6 | 6 |
| secret key or session token, anywhere | 0 | 0 | 0 | 0 | 0 | 0 |
| any value in an error text | 0 | 0 | 0 | 0 | 0 | 0 |
| access key id in a log line | 288 | 288 | 288 | 360 | 360 | 360 |
| endpoint password in a log line | 56 | 56 | 0 | 56 | 56 | 0 |

*Before* (`51d85417e`) and `ab9d2f35f` are release wheels. *Head* is the CI wheel of `e479af4be` and of
`6fcdf4a26`, which give the same figures. The CI wheel of staging `8ca0c99ef` gives the figures of
*before*.

The access key id lines are four for each Glue or S3 Tables call: DEBUG and TRACE from
`aws_smithy_runtime::client::orchestrator` and `aws_sigv4::http_request::sign`, which show the
resolved identity's key id and the credential scope, never the secret. They come from the catalog
clients of the AWS SDK, not from the storage, and are the same before and after. No storage request
put a value in a log line, before or after.

The password lines are DEBUG and TRACE lines of `hyper_util::client::legacy::pool`, in the engine's
reads and writes (`fs.s3a.endpoint`): the pool names its connections by the URL's authority. They
were the same before and at `ab9d2f35f`. `ea2c50142` drops the user and password from the engine's
endpoint, and on the head's wheel no line holds the password, while the engine's write and reads
still reach the stand-in.

`StorageConfig`'s `Debug` prints its properties, `s3.endpoint` among them, as it did before. No line
of the whole-stack runs came from it.

## 6. Other checks

All runs had `AWS_PROFILE` unset, `AWS_CONFIG_FILE` and `AWS_SHARED_CREDENTIALS_FILE` set to
`/dev/null` and `AWS_EC2_METADATA_DISABLED=true`. No run called AWS. *Head* is `6fcdf4a26`, the last
merge of staging (`8ca0c99ef`, with #1689). The commits after it change only this document.

| Check | Result |
|---|---|
| `cargo nextest run` for the new crate and the Glue and S3 Tables crates at the head, without the Docker binaries `file_io_s3_test` and `glue_catalog_test` | 238 passed, 1 skipped (the child of the credential tests) |
| `cargo nextest run --all-features` for all 19 crates of the vendored workspace, in two commands that name them with `-p`, without the same Docker binaries, at `b84341e10` | The seven crates this branch touches (`repark-iceberg-io`, `repark-iceberg-catalog`, `iceberg`, `iceberg-datafusion`, the Glue and S3 Tables crates and the new one): 1,743 passed, 14 skipped. The other twelve: 4,610 passed, 15 skipped. The `Vendored Iceberg` workflow cannot run this yet, because its filter names `file_io_gcs_test`, a binary that left with the OpenDAL crate (`vendor/iceberg-rust/PROVENANCE.md`) |
| `cargo test --all-features --doc` for the same 19 crates | 94 passed, 14 ignored |
| `cargo nextest run -p repark-iceberg` at the head | 1,292 passed, 2 skipped |
| `cargo nextest run -p repark-core` at the head | 1,901 passed, 2 skipped |
| `catalog::hadoop::` of `repark-iceberg`, `--stress-count 200`, `TMPDIR` on disk | 200 of 200 runs passed at `ab9d2f35f` (57 tests each), at `b84341e10` and at the head (60 tests each, after staging brought #1672 and #1673) |
| The same with `TMPDIR` on tmpfs (`/dev/shm`) | 200 of 200 runs passed at each of the same three builds |
| `cargo clippy --all-targets -- -D warnings -A clippy::disallowed_methods` for `repark-iceberg`, `repark-core` and the three changed vendored crates at the head, and for `repark-python` and `repark-ta` at `ab9d2f35f` | clean |
| The same for `repark-sql`, `repark-spark` and `repark-distributed` at `ab9d2f35f` | three findings in `repark-core/src/named_sources.rs` and `session/write_postgres.rs` (`unused_self`, `unused_async`), which this branch does not touch; staging `8b7289afb` gives the same three. With those two lints allowed, clean |
| `make rust-panic-ban` at the head | clean |
| The static gates of `make ci` and `make verify`, run one by one, without `rust-clippy`, `rust-check` and `test`, which build the whole workspace; the pre-commit gates at every commit | clean |
| `cargo deny check all`, `cargo audit` | clean. The merges of staging did not change a lockfile |
| The steps of CI's `python` job at the head | clean; parity-harness tests 1,759 passed, 16 skipped |
| `cargo metadata --locked --offline` for both workspaces at the head | passes |
| `make qualify-safety` on the CI wheel of the head, Java 17 | PASS, 923 cases: MATCH 593, IMPROVED 141, REPARK_REFUSES 81, BOTH_REFUSE 70, EXPECTED_OVERFLOW 38. The CI wheel of staging `8ca0c99ef` gives the same verdict in every case |
| `make golden-check` on the same wheel, level `exact` | 67 tables and 1,001 steps; Spark EQUAL (logical), baseline EQUAL (exact) |
| The Iceberg matrix on the CI wheel of the head, one run for each of the 14 families, against the stored matrix `2026-12-23-ipar2-e43f0e80` | EQUAL 827 of the 844 cells Spark answers; no cell moved. The CI wheel of staging `8ca0c99ef`, run the same way, gives the same matrix, and cell by cell the two wheels give 973 identical answers and 10 that are equal once snapshot ids and times are set aside |
| The same matrix in one session for all families | The same matrix as staging's wheel in the same layout. 11 cells move against the stored matrix on both: 10 `P-ORPHAN-*` cells refuse because the `local` family leaves a damaged table in `hc.ns`, and `CAT-DEFAULT-CATALOG` depends on earlier cells; each passes in a run of its own |
| The matrix on the Glue and S3 Tables stand-ins, one session each, judged against the local answers | The same judgements as staging's wheel on both (Glue: EQUAL 862, CATALOG-DIFFERENCE 50, NOT-APPLICABLE 53, DIFFERENT 18; S3 Tables: EQUAL 840, CATALOG-DIFFERENCE 82, NOT-APPLICABLE 53, DIFFERENT 8). Cell by cell, 918 and 919 answers identical, 9 and 8 equal once snapshot ids are set aside, and 3 (`P-RTP-*`) that name a metadata file by a random id, as two runs of the same wheel do |
| The same replays on the CI wheel of `e479af4be`, against the release wheel of `51d85417e` | The same: safety gives the same verdict in every case, golden is EQUAL, the matrix moves no cell, and the stand-in judgements are the same |

## 7. What left

### Lockfiles

Both lockfiles were updated offline. No version of a package that stayed moved.

| Lockfile | Left | Came in |
|---|---|---|
| `Cargo.lock` | 15: `crc32c` 0.6.8, `dlv-list` 0.5.2, `hmac` 0.12.1, `home` 0.5.12, `iceberg-storage-opendal` 0.9.1, `opendal` 0.55.0, `ordered-multimap` 0.7.3, `quick-xml` 0.37.5 and 0.38.4, `rand` 0.8.8, `rand_chacha` 0.3.1, `rand_core` 0.6.4, `reqsign` 0.16.5, `rust-ini` 0.21.3, `sha2` 0.10.9 | `iceberg-storage-object-store` 0.9.1 |
| `vendor/iceberg-rust/Cargo.lock` | 38: the 15 above, and 23 that only the Azure, GCS and OSS features used (`aes`, `base64ct`, `block-padding`, `cbc`, `cipher`, `const-oid` 0.9.6, `der`, `inout`, `jsonwebtoken`, `num-bigint-dig`, `pbkdf2`, `pem`, `pem-rfc7468`, `pkcs1`, `pkcs5`, `pkcs8`, `rsa`, `salsa20`, `scrypt`, `signature`, `simple_asn1`, `spin` 0.9.9, `spki`) | `iceberg-storage-object-store` 0.9.1, and `quick-xml` 0.39.4, which RePark's lockfile already had for `object_store` |

`webpki-roots` stays: the new crate turns on reqwest's `rustls-tls`, as OpenDAL did, so the TLS
features of `reqwest`, `rustls`, `hyper-rustls` and `aws-smithy-http-client` are those of staging.
`quick-xml` now has one copy in RePark's lockfile, 0.39.4.

### Files and tests

The 24 files of `vendor/iceberg-rust/crates/storage/opendal/` left, and `src/utils/redact.rs` moved
to the new crate. RePark built that crate with the features `opendal-fs`, `opendal-memory` and
`opendal-s3` only (`cargo tree -e features -i iceberg-storage-opendal` on staging: `default`,
`opendal-fs`, `opendal-memory`, `opendal-s3`, `reqsign`; OpenDAL `services-fs`, `services-memory`,
`services-s3`). The Azure, GCS and OSS modules were never in RePark's build. Only the vendored
workflow compiled them, for its `--all-features` test run.

| Tests that left | Count | Covered now by |
|---|---:|---|
| Azure Data Lake (`src/azdls*`) | 75 | nothing: the backend was never built |
| GCS and OSS (`src/gcs.rs`, `src/oss.rs`, `tests/file_io_gcs_test.rs`) | 5 | nothing: the backends were never built |
| The rest of the crate: `src/lib.rs` 41, `src/s3.rs` 6, `src/storage_impl.rs` 5, `src/utils.rs` 3, `src/utils/wire_path.rs` 6, `src/utils/wire_path_tests.rs` 28 | 89 | 17 of them are about GCS, OSS or Azure. Those about OpenDAL's operator cache have no counterpart. The memory and local ones are now the io crate's storages, whose tests did not change. The S3 ones (scheme aliases, bucket-root keys, `client.list-stat-concurrency`, dot segments, listed keys outside the prefix, redacted locations) are the wire tests of the new crate |
| Redaction (`src/utils/redact.rs`) | 26 | 24 moved with the file; the 2 of the OpenDAL retry interceptor left with it |
| Docker S3 (`tests/file_io_s3_test.rs`) | 8 | 5 moved; the 3 of the OpenDAL credential loader hook left with it |
| Lost reply (`tests/lost_reply_test.rs`) | 2 | moved |

The wire tests of the new crate: 15 against a recording S3 server, among them web identity and
assume-role against a local STS, a listing that strays from its prefix, and the planted secrets of
section 5.

### Size

Release builds of the wheel, the same command and target directory for both:

| | Before | After | Change |
|---|---:|---:|---:|
| wheel | 88,867,293 B | 88,069,886 B | −797,407 B (−0.9 %) |
| `repark/_native.abi3.so` | 277,912,696 B | 275,794,656 B | −2,118,040 B (−0.8 %) |
| strings `opendal` or `reqsign` in the library | 1,224 | 0 | |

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

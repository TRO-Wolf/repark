from __future__ import annotations

import base64
import json
import re
from collections.abc import Iterator

import pytest
from _signed_get_table import ServiceAnswerError
from _stand_in_masks import LEARNED, scrubbed, scrubbed_value
from test_aws_acceptance_stale_append import masked
from test_aws_acceptance_stand_in_assumptions import Names, absent_name, refusal

ACCOUNT = "7" * 12
SPACED_ACCOUNT = "-".join(["7" * 4] * 3)
ROLE = "made-up-ci-role"
SESSION = "made-up-ci-session"
USER = "made-up-ci-user"
REAL = "made-up-table-bucket-with-a-really-long-name-xyz"
PREFIX = "testing_r51632315342a1_si_"
KEY_ID = "AS" + "IA" + "X" * 16
LONG_KEY_ID = "AK" + "IA" + "Y" * 16
ROLE_ID = "AR" + "OA" + "X" * 17
STS_HEAD = b"!\n\torigin_ec"
WORDY_TOKEN = "made-up-token-body-" * 4
REVIEWED_TOKEN = base64.b64encode(STS_HEAD).decode() + "made-up-token-body-" * 3
TOKEN = base64.b64encode(STS_HEAD + b"made-up session token, built in the test, 2026 " * 4).decode()
SECRET = base64.b64encode(b"made-up secret access key 12345").decode()[:40]
ARN = f"arn:aws:s3tables:us-east-1:{ACCOUNT}:bucket/{REAL}"
SETTINGS = (
    ("spark.sql.catalog.s3tables_catalog", "org.apache.iceberg.spark.SparkCatalog"),
    ("spark.sql.catalog.s3tables_catalog.warehouse", ARN),
)
NAMES = Names("s3tables_catalog", "testing_repark_acceptance", PREFIX, SETTINGS)
CHANGED = absent_name(ARN, PREFIX)
CUT = CHANGED.split("-absent-")[0]
PIECES = {
    "account": ACCOUNT,
    "account with dashes": SPACED_ACCOUNT,
    "role": ROLE,
    "session": SESSION,
    "user": USER,
    "real bucket": REAL,
    "changed bucket": CHANGED,
    "cut of real": CUT,
    "key id": KEY_ID,
    "long-term key id": LONG_KEY_ID,
    "role id": ROLE_ID,
    "token": TOKEN,
    "reviewed token": REVIEWED_TOKEN,
    "wordy token": WORDY_TOKEN,
    "secret": SECRET,
}
PRIMER = (
    f"User: arn:aws:sts::{ACCOUNT}:assumed-role/{ROLE}/{SESSION} is not authorized; "
    f"arn:aws:iam::{ACCOUNT}:user/{USER} neither"
)
DENIED = (
    f"User: arn:aws:sts::{ACCOUNT}:assumed-role/{ROLE}/{SESSION} is not authorized to perform: "
    f"s3tables:ListNamespaces on resource: arn:aws:s3tables:us-east-1:{ACCOUNT}:bucket/{CHANGED} "
    "because no identity-based policy allows the s3tables:ListNamespaces action"
)
REVIEWED = {
    "bare account": f"the account {ACCOUNT} has no statement",
    "account after underscore": f"acct_{ACCOUNT}_x",
    "account hyphenated": SPACED_ACCOUNT,
    "iam role arn": f"arn:aws:iam::{ACCOUNT}:role/{ROLE}",
    "sts assumed-role arn": f"arn:aws:sts::{ACCOUNT}:assumed-role/{ROLE}/{SESSION}",
    "User sentence": DENIED,
    "aws-cn table arn": f"arn:aws-cn:s3tables:cn-north-1:{ACCOUNT}:bucket/{REAL}/table/0a1b",
    "aws-us-gov glue arn": (
        f"arn:aws-us-gov:glue:us-gov-west-1:{ACCOUNT}:table/testing_repark_acceptance/"
        f"{PREFIX}versions"
    ),
    "aws-iso-b kms arn": f"arn:aws-iso-b:kms:us-isob-east-1:{ACCOUNT}:key/0a1b",
    "aws-eusc arn": f"arn:aws-eusc:s3tables:eusc-de-east-1:{ACCOUNT}:bucket/{REAL}",
    "upper-case ARN": f"ARN:AWS:S3TABLES:US-EAST-1:{ACCOUNT}:BUCKET/{REAL.upper()}",
    "arn glued to a word": f"resource:arn:aws:s3tables:us-east-1:{ACCOUNT}:bucket/{REAL}",
    "url-encoded arn in a path": (
        f"GET /namespaces/arn%3Aaws%3As3tables%3Aus-east-1%3A{ACCOUNT}%3Abucket%2F{REAL}"
    ),
    "double-encoded arn (canonical uri)": (
        f"/namespaces/arn%253Aaws%253As3tables%253Aus-east-1%253A{ACCOUNT}%253Abucket%252F{REAL}"
    ),
    "json-escaped arn": (
        f'{{\\"resource\\":\\"arn:aws:s3tables:us-east-1:{ACCOUNT}:bucket/{REAL}\\"}}'
    ),
    "account host with scheme": (
        f"https://{ACCOUNT}.s3-control.us-east-1.amazonaws.com/v20180820/configuration"
    ),
    "account host bare": f"dispatch to {ACCOUNT}.s3-control.us-east-1.amazonaws.com failed",
    "real bucket in prose": f"the table bucket {REAL} does not exist.",
    "changed bucket in prose": f"no statement for {CHANGED}",
    "cut of real in prose": f"bucket {CUT} is cut",
    "role name alone": f"the role {ROLE} may not list",
    "role id with session": f"principal {ROLE_ID}:{SESSION}",
    "access key id": f"<AWSAccessKeyId>{KEY_ID}</AWSAccessKeyId>",
    "session token in a canonical string": f"x-amz-security-token:{REVIEWED_TOKEN}",
}
OWN = {
    "account in json": f'{{"AccountId": "{ACCOUNT}"}}',
    "account between letters": f"acct{ACCOUNT}x",
    "lower-case encoded arn": (
        f"tableBucketARN=arn%3aaws%3as3tables%3aus-east-1%3a{ACCOUNT}%3abucket%2f{REAL}"
    ),
    "triple-encoded arn": (
        f"arn%25253Aaws%25253As3tables%25253Aus-east-1%25253A{ACCOUNT}%25253Abucket%25252F{REAL}"
    ),
    "role arn with a path": f"arn:aws:iam::{ACCOUNT}:role/service-role/{ROLE}",
    "user arn": f"arn:aws:iam::{ACCOUNT}:user/{USER}",
    "role after role/": f"may not assume role/{ROLE} here",
    "assumed-role outside an arn": f"as assumed-role/{ROLE}/{SESSION} it may not",
    "session name alone": f"the session {SESSION} ended",
    "user name alone": f"the user {USER.upper()} may not",
    "role id after underscore": f"principal_{ROLE_ID}",
    "key id in a credential scope": (
        f"Credential={KEY_ID}/20261224/us-east-1/s3tables/aws4_request, SignedHeaders=host"
    ),
    "long-term key id in prose": f"the key {LONG_KEY_ID} is not valid",
    "key id after underscore": f"id_{KEY_ID}_x",
    "secret in a config line": f"aws_secret_access_key = {SECRET}",
    "secret in json": f'{{"SecretAccessKey": "{SECRET}"}}',
    "token in json": f'{{"SessionToken": "{TOKEN}"}}',
    "token in a config line": f"aws_session_token={WORDY_TOKEN}",
    "token in a presigned url": f"?X-Amz-Security-Token={WORDY_TOKEN}&X-Amz-Date=20261224T120000Z",
    "token alone": f"a token {TOKEN} in prose",
    "real bucket after an encoded slash": f"warehouse%2F{REAL}%2Fmetadata",
    "real bucket upper-case": f"the bucket {REAL.upper()} is there",
    "changed bucket double-encoded": f"bucket%252F{CHANGED}",
    "changed bucket after a word character": f"x_{CHANGED}",
}
INPUTS = {**REVIEWED, **OWN}
PRIMED = ("role name alone", "session name alone", "user name alone")
SHARED = (
    "bare account",
    "account after underscore",
    "account hyphenated",
    "account in json",
    "account between letters",
    "iam role arn",
    "sts assumed-role arn",
    "double-encoded arn (canonical uri)",
    "triple-encoded arn",
    "lower-case encoded arn",
    "role id with session",
    "role id after underscore",
    "access key id",
    "key id in a credential scope",
    "long-term key id in prose",
    "key id after underscore",
    "session token in a canonical string",
    "secret in a config line",
    "secret in json",
    "token in json",
    "token in a config line",
    "token in a presigned url",
    "token alone",
)
KEPT = (
    "testing_repark_acceptance",
    "AccessDeniedException",
    "snapshot 1234567890123 of 12345678901 rows",
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    "20261224T120000Z",
)


@pytest.fixture(autouse=True)
def _nothing_learned() -> Iterator[None]:
    LEARNED.clear()
    yield
    LEARNED.clear()


def kept(text: str) -> list[str]:
    return [name for name, value in PIECES.items() if value.lower() in text.lower()]


def test_the_inputs_have_the_shapes_they_stand_for() -> None:
    assert len(REVIEWED) == 24
    assert re.fullmatch(r"ASIA[A-Z0-9]{16}", KEY_ID)
    assert re.fullmatch(r"AKIA[A-Z0-9]{16}", LONG_KEY_ID)
    assert TOKEN[:16] == REVIEWED_TOKEN[:16] and len(TOKEN) >= 100
    assert all(re.search(shape, TOKEN) for shape in ("[0-9]", "[A-Z]", "[a-z]"))
    assert len(SECRET) == 40 and len(CHANGED) == 63


@pytest.mark.parametrize("label", list(INPUTS))
def test_the_masker_keeps_nothing_of_the_account_names_or_credentials(label: str) -> None:
    if label in PRIMED:
        scrubbed(PRIMER, NAMES)
    shown = scrubbed(INPUTS[label], NAMES)
    assert kept(shown) == [], shown


@pytest.mark.parametrize("label", SHARED)
def test_the_shared_masker_of_the_older_legs_keeps_no_account_or_credential(label: str) -> None:
    shown = masked(INPUTS[label])
    assert kept(shown) == [], shown


def test_the_shared_masker_masks_the_credentials_it_runs_with(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    key = "made-up-access-key-id"
    for name, value in (
        ("AWS_ACCESS_KEY_ID", key),
        ("AWS_SECRET_ACCESS_KEY", SECRET),
        ("AWS_SESSION_TOKEN", WORDY_TOKEN),
    ):
        monkeypatch.setenv(name, value)
    shown = masked(f"signed with {key} and {SECRET} and then {WORDY_TOKEN} ended")
    assert key not in shown and kept(shown) == [], shown


def test_a_signature_refusal_keeps_nothing_in_its_record_its_text_or_a_notice() -> None:
    message = (
        "The request signature we calculated does not match the signature you provided.\n\n"
        "The Canonical String for this request should have been\n'GET\n/get-table\n"
        f"name={PREFIX}tokens&namespace=testing_repark_acceptance&tableBucketARN="
        f"arn%3Aaws%3As3tables%3Aus-east-1%3A{ACCOUNT}%3Abucket%2F{REAL}\n"
        f"host:s3tables.us-east-1.amazonaws.com\nx-amz-date:20261224T120000Z\n"
        f"x-amz-security-token:{TOKEN}\n\nhost;x-amz-date;x-amz-security-token\n"
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855'\n"
    )
    body = json.dumps({"message": message}).encode()
    failure = ServiceAnswerError(403, "InvalidSignatureException", body)
    record = json.dumps(refusal(failure, NAMES))
    notice = scrubbed_value([f"AccessDeniedException: {message}"], NAMES)[0]
    for shown in (record, notice, scrubbed(str(failure), NAMES)):
        assert kept(shown) == [], shown


def test_the_masker_keeps_what_the_records_need() -> None:
    scrubbed(PRIMER, NAMES)
    for text in KEPT:
        assert scrubbed(text, NAMES) == text
    assert scrubbed(f"{PREFIX}tokens", NAMES) == "<prefix>tokens"
    assert scrubbed(DENIED, NAMES) == (
        "User: <sts-arn> is not authorized to perform: s3tables:ListNamespaces on resource: "
        "<s3tables-arn> because no identity-based policy allows the s3tables:ListNamespaces action"
    )

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::error::Error as StdError;
use std::fmt::{self, Display, Formatter};
use std::time::Duration;

use opendal::layers::RetryInterceptor;

const REDACTED: &str = "REDACTED";

const URL_SCHEME_SEPARATOR: &str = "://";

const TRAILING_TEXT_PUNCTUATION: [char; 3] = [')', ',', ':'];

const MAX_SOURCE_DEPTH: usize = 16;

const ALLOWED_QUERY_PARAMETERS: [&str; 34] = [
    "api-version",
    "blockid",
    "blocklisttype",
    "comp",
    "copyid",
    "delimiter",
    "include",
    "marker",
    "maxresults",
    "prefix",
    "prevsnapshot",
    "restype",
    "rscc",
    "rscd",
    "rsce",
    "rscl",
    "rsct",
    "se",
    "si",
    "sip",
    "ske",
    "skoid",
    "sks",
    "skt",
    "sktid",
    "skv",
    "snapshot",
    "sp",
    "spr",
    "sr",
    "srt",
    "ss",
    "st",
    "sv",
];

#[derive(Debug)]
pub(crate) struct RedactedError {
    message: String,
    source: Option<Box<RedactedError>>,
}

impl RedactedError {
    pub(crate) fn new(error: &(dyn StdError + 'static)) -> Self {
        let mut messages = std::iter::successors(Some(error), |&level| level.source())
            .take(MAX_SOURCE_DEPTH)
            .map(|level| redact_url_query_values(&level.to_string()))
            .collect::<Vec<_>>()
            .into_iter()
            .rev();
        let mut redacted = Self {
            message: messages.next().unwrap_or_default(),
            source: None,
        };
        for message in messages {
            redacted = Self {
                message,
                source: Some(Box::new(redacted)),
            };
        }
        redacted
    }
}

impl Display for RedactedError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl StdError for RedactedError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.source
            .as_deref()
            .map(|source| source as &(dyn StdError + 'static))
    }
}

pub(crate) struct RedactingRetryInterceptor;

impl RetryInterceptor for RedactingRetryInterceptor {
    fn intercept(&self, error: &opendal::Error, retry_after: Duration) {
        tracing::warn!(
            retry_after_seconds = retry_after.as_secs_f64(),
            error = %redact_url_query_values(&error.to_string()),
            "retrying a storage operation"
        );
    }
}

pub(crate) fn redact_url_query_values(text: &str) -> String {
    let mut redacted = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(separator) = rest.find(URL_SCHEME_SEPARATOR) {
        let body_start = separator + URL_SCHEME_SEPARATOR.len();
        redacted.push_str(&rest[..body_start]);
        let after_separator = &rest[body_start..];
        let body_end = after_separator
            .find(is_url_terminator)
            .unwrap_or(after_separator.len());
        let body = &after_separator[..body_end];
        let url_body = body.trim_end_matches(TRAILING_TEXT_PUNCTUATION);
        push_redacted_url_body(url_body, &mut redacted);
        redacted.push_str(&body[url_body.len()..]);
        rest = &after_separator[body_end..];
    }
    redacted.push_str(rest);
    redacted
}

fn is_url_terminator(character: char) -> bool {
    character.is_whitespace() || character.is_control() || matches!(character, '"' | '<' | '>')
}

pub(crate) fn redacted_location(location: &str) -> String {
    let (scheme, rest) = match location.find(URL_SCHEME_SEPARATOR) {
        Some(separator) => location.split_at(separator + URL_SCHEME_SEPARATOR.len()),
        None => ("", location),
    };
    let mut redacted = String::with_capacity(location.len());
    push_percent_encoded_terminators(scheme, &mut redacted);
    let rest = match user_info_password_span(rest) {
        Some((user, after_password)) => {
            push_percent_encoded_terminators(user, &mut redacted);
            redacted.push(':');
            redacted.push_str(REDACTED);
            after_password
        }
        None => rest,
    };
    let (before_fragment, fragment) = match rest.split_once('#') {
        Some((before_fragment, fragment)) => (before_fragment, Some(fragment)),
        None => (rest, None),
    };
    let (path, query) = match before_fragment.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (before_fragment, None),
    };
    push_percent_encoded_terminators(path, &mut redacted);
    if let Some(query) = query {
        redacted.push('?');
        for (index, parameter) in query.split('&').enumerate() {
            if index > 0 {
                redacted.push('&');
            }
            let mut redacted_parameter = String::new();
            push_redacted_query_parameter(parameter, &mut redacted_parameter);
            push_percent_encoded_terminators(&redacted_parameter, &mut redacted);
        }
    }
    if let Some(fragment) = fragment {
        redacted.push('#');
        if !fragment.is_empty() {
            redacted.push_str(REDACTED);
        }
    }
    redacted
}

fn user_info_password_span(authority_and_rest: &str) -> Option<(&str, &str)> {
    let colon = authority_and_rest.find(':')?;
    let user = &authority_and_rest[..colon];
    if user.contains(['@', '/', '?', '#']) {
        return None;
    }
    let user_info_end = authority_and_rest.rfind('@')?;
    Some((user, &authority_and_rest[user_info_end..]))
}

fn push_percent_encoded_terminators(text: &str, redacted: &mut String) {
    for character in text.chars() {
        if is_url_terminator(character) {
            let mut utf8 = [0_u8; 4];
            for byte in character.encode_utf8(&mut utf8).bytes() {
                redacted.push_str(&format!("%{byte:02X}"));
            }
        } else {
            redacted.push(character);
        }
    }
}

fn push_redacted_url_body(url_body: &str, redacted: &mut String) {
    let (before_fragment, fragment) = match url_body.split_once('#') {
        Some((before_fragment, fragment)) => (before_fragment, Some(fragment)),
        None => (url_body, None),
    };
    match before_fragment.split_once('?') {
        Some((location, query)) => {
            push_redacted_location(location, redacted);
            redacted.push('?');
            for (index, parameter) in query.split('&').enumerate() {
                if index > 0 {
                    redacted.push('&');
                }
                push_redacted_query_parameter(parameter, redacted);
            }
        }
        None => push_redacted_location(before_fragment, redacted),
    }
    if let Some(fragment) = fragment {
        redacted.push('#');
        if !fragment.is_empty() {
            redacted.push_str(REDACTED);
        }
    }
}

fn push_redacted_location(location: &str, redacted: &mut String) {
    let (authority, path) = location.split_at(location.find('/').unwrap_or(location.len()));
    match authority.rsplit_once('@') {
        Some((user_info, host)) => {
            match user_info.split_once(':') {
                Some((user, _)) => {
                    redacted.push_str(user);
                    redacted.push(':');
                    redacted.push_str(REDACTED);
                }
                None => redacted.push_str(user_info),
            }
            redacted.push('@');
            redacted.push_str(host);
        }
        None => redacted.push_str(authority),
    }
    redacted.push_str(path);
}

fn push_redacted_query_parameter(parameter: &str, redacted: &mut String) {
    match parameter.split_once('=') {
        _ if parameter.is_empty() => {}
        Some((key, _)) if is_allowed_query_parameter(key) => redacted.push_str(parameter),
        Some((key, _)) => {
            redacted.push_str(key);
            redacted.push('=');
            redacted.push_str(REDACTED);
        }
        None if is_allowed_query_parameter(parameter) => redacted.push_str(parameter),
        None => redacted.push_str(REDACTED),
    }
}

fn is_allowed_query_parameter(key: &str) -> bool {
    ALLOWED_QUERY_PARAMETERS
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(key))
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;
    use std::fmt::{self, Display, Formatter};
    use std::time::Duration;

    use opendal::layers::RetryInterceptor;

    use super::{
        RedactedError, RedactingRetryInterceptor, redact_url_query_values, redacted_location,
    };
    use crate::utils::from_opendal_error;
    use crate::utils::test_support::{ThreadEventCapture, error_chain_texts};

    #[test]
    fn test_sas_signature_is_redacted_and_the_rest_of_the_url_is_kept() {
        assert_eq!(
            redact_url_query_values(
                "url: https://myaccount.dfs.core.windows.net/myfs/a.parquet?action=getStatus&sv=2024-01-01&se=2030-01-01T00%3A00%3A00Z&sp=r&sig=abc%2Bdef%3D, called: send"
            ),
            "url: https://myaccount.dfs.core.windows.net/myfs/a.parquet?action=REDACTED&sv=2024-01-01&se=2030-01-01T00%3A00%3A00Z&sp=r&sig=REDACTED, called: send"
        );
    }

    #[test]
    fn test_every_url_in_the_text_is_redacted() {
        assert_eq!(
            redact_url_query_values(
                "first https://a.example/p?sig=one then http://b.example:8080/q/r?sv=1&token=two (https://c.example/?Signature=three)"
            ),
            "first https://a.example/p?sig=REDACTED then http://b.example:8080/q/r?sv=1&token=REDACTED (https://c.example/?Signature=REDACTED)"
        );
    }

    #[test]
    fn test_text_around_a_url_keeps_its_punctuation() {
        assert_eq!(
            redact_url_query_values(
                "error sending request for url (https://h.example/p?sig=s1): client error (Connect)"
            ),
            "error sending request for url (https://h.example/p?sig=REDACTED): client error (Connect)"
        );
        assert_eq!(
            redact_url_query_values("context: { url: https://h.example/p?sig=s2, path: p }"),
            "context: { url: https://h.example/p?sig=REDACTED, path: p }"
        );
        assert_eq!(
            redact_url_query_values("headers: {\"location\": \"https://h.example/p?sig=s3\"}"),
            "headers: {\"location\": \"https://h.example/p?sig=REDACTED\"}"
        );
        assert_eq!(
            redact_url_query_values(
                "<Url>https://h.example/p?sig=s4</Url>\nnext https://h.example/p?sig=s5\tend"
            ),
            "<Url>https://h.example/p?sig=REDACTED</Url>\nnext https://h.example/p?sig=REDACTED\tend"
        );
    }

    #[test]
    fn test_an_encoded_ampersand_stays_inside_the_redacted_value() {
        assert_eq!(
            redact_url_query_values("https://h.example/p?sig=abc%26sv%3D2024-01-01&sv=2020-02-02"),
            "https://h.example/p?sig=REDACTED&sv=2020-02-02"
        );
    }

    #[test]
    fn test_a_parameter_without_a_value_is_redacted_unless_allowed() {
        assert_eq!(
            redact_url_query_values("https://h.example/p?bare-secret&comp&sig=&sv="),
            "https://h.example/p?REDACTED&comp&sig=REDACTED&sv="
        );
    }

    #[test]
    fn test_a_repeated_parameter_is_redacted_every_time() {
        assert_eq!(
            redact_url_query_values("https://h.example/p?sig=one&sv=1&sig=two&sv=2&&sig=three"),
            "https://h.example/p?sig=REDACTED&sv=1&sig=REDACTED&sv=2&&sig=REDACTED"
        );
    }

    #[test]
    fn test_a_fragment_is_redacted() {
        assert_eq!(
            redact_url_query_values("https://h.example/p?sv=1&sig=s1#access_token=t1 next"),
            "https://h.example/p?sv=1&sig=REDACTED#REDACTED next"
        );
        assert_eq!(
            redact_url_query_values("https://h.example/p#frag?sig=s2"),
            "https://h.example/p#REDACTED"
        );
        assert_eq!(
            redact_url_query_values("https://h.example/p#"),
            "https://h.example/p#"
        );
    }

    #[test]
    fn test_parameter_names_match_the_allowlist_without_regard_to_case() {
        assert_eq!(
            redact_url_query_values(
                "https://h.example/p?SV=1&Sp=r&MaxResults=5&API-VERSION=2&SIG=s1&Sig=s2&sIg=s3"
            ),
            "https://h.example/p?SV=1&Sp=r&MaxResults=5&API-VERSION=2&SIG=REDACTED&Sig=REDACTED&sIg=REDACTED"
        );
    }

    #[test]
    fn test_an_encoded_parameter_name_is_not_decoded_into_the_allowlist() {
        assert_eq!(
            redact_url_query_values("https://h.example/p?s%76=1&%73ig=s1"),
            "https://h.example/p?s%76=REDACTED&%73ig=REDACTED"
        );
    }

    #[test]
    fn test_secrets_of_other_backends_are_redacted_by_default() {
        assert_eq!(
            redact_url_query_values(
                "https://bucket.s3.us-east-1.amazonaws.com/k?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIDEXAMPLE%2F20240101%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Security-Token=session-token&X-Amz-Signature=s3-signature&prefix=k"
            ),
            "https://bucket.s3.us-east-1.amazonaws.com/k?X-Amz-Algorithm=REDACTED&X-Amz-Credential=REDACTED&X-Amz-Security-Token=REDACTED&X-Amz-Signature=REDACTED&prefix=k"
        );
        assert_eq!(
            redact_url_query_values(
                "https://storage.googleapis.com/b/o?X-Goog-Credential=gcs-credential&X-Goog-Signature=gcs-signature"
            ),
            "https://storage.googleapis.com/b/o?X-Goog-Credential=REDACTED&X-Goog-Signature=REDACTED"
        );
        assert_eq!(
            redact_url_query_values(
                "https://b.oss-cn-hangzhou.aliyuncs.com/o?OSSAccessKeyId=oss-key&Expires=1&Signature=oss-signature&security-token=oss-token"
            ),
            "https://b.oss-cn-hangzhou.aliyuncs.com/o?OSSAccessKeyId=REDACTED&Expires=REDACTED&Signature=REDACTED&security-token=REDACTED"
        );
        assert_eq!(
            redact_url_query_values(
                "https://sts.amazonaws.com/?Action=AssumeRoleWithWebIdentity&WebIdentityToken=web-identity-jwt&Version=2011-06-15"
            ),
            "https://sts.amazonaws.com/?Action=REDACTED&WebIdentityToken=REDACTED&Version=REDACTED"
        );
    }

    #[test]
    fn test_punctuation_inside_a_value_stays_redacted() {
        assert_eq!(
            redact_url_query_values("https://h.example/p?sig=a,b)c;d'e]f}g&sv=1"),
            "https://h.example/p?sig=REDACTED&sv=1"
        );
        assert_eq!(
            redact_url_query_values("https://h.example/p?sv=1&sig=SEC,RETI, next"),
            "https://h.example/p?sv=1&sig=REDACTED, next"
        );
        assert_eq!(
            redact_url_query_values("(https://h.example/p?sig=a,b)c): next"),
            "(https://h.example/p?sig=REDACTED): next"
        );
        assert_eq!(
            redact_url_query_values("{ url: https://h.example/p?sig=a;b'c]d}e }"),
            "{ url: https://h.example/p?sig=REDACTED }"
        );
    }

    #[test]
    fn test_a_user_info_password_is_redacted_and_the_user_is_kept() {
        assert_eq!(
            redact_url_query_values(
                "url: http://user:UserInfoPassword@127.0.0.1:9000/bucket/key.parquet, called"
            ),
            "url: http://user:REDACTED@127.0.0.1:9000/bucket/key.parquet, called"
        );
        assert_eq!(
            redact_url_query_values("https://user:pa%40ss:word@h.example?sig=s1#f"),
            "https://user:REDACTED@h.example?sig=REDACTED#REDACTED"
        );
        assert_eq!(
            redact_url_query_values("https://:secret@h.example/p https://user:@h.example/p"),
            "https://:REDACTED@h.example/p https://user:REDACTED@h.example/p"
        );
        assert_eq!(
            redact_url_query_values("https://a:b@c@h.example/p"),
            "https://a:REDACTED@h.example/p"
        );
        for kept in [
            "abfss://myfs@myaccount.dfs.core.windows.net/dir/a.parquet",
            "wasbs://container@myaccount.blob.core.windows.net/a",
            "https://h.example:8443/p/user:x@y",
            "https://h.example/p?prefix=a",
        ] {
            assert_eq!(redact_url_query_values(kept), kept);
        }
    }

    #[test]
    fn test_retry_interceptor_warns_with_the_delay_and_the_redacted_error() {
        let error = opendal::Error::new(opendal::ErrorKind::Unexpected, "send http request")
            .with_context(
                "url",
                "https://h.example/myfs/a.parquet?action=getStatus&sv=1&sig=RetrySecret",
            )
            .set_temporary();
        let capture = ThreadEventCapture::start();

        RedactingRetryInterceptor.intercept(&error, Duration::from_millis(1500));

        let events = capture.events();
        assert_eq!(events.len(), 1, "{events:#?}");
        let event = &events[0];
        assert_eq!(event.level, tracing::Level::WARN);
        assert!(
            event.target.starts_with("iceberg_storage_opendal"),
            "{events:#?}"
        );
        assert_eq!(
            event.fields.get("retry_after_seconds").map(String::as_str),
            Some("1.5")
        );
        assert_eq!(
            event.fields.get("error").map(String::as_str),
            Some(
                "Unexpected (temporary) at , context: { url: https://h.example/myfs/a.parquet?action=REDACTED&sv=1&sig=REDACTED } => send http request"
            )
        );
        assert!(
            !format!("{events:?}").contains("RetrySecret"),
            "{events:#?}"
        );
    }

    #[test]
    fn test_a_url_without_a_query_is_unchanged() {
        for text in [
            "https://myaccount.dfs.core.windows.net/myfs/a.parquet",
            "abfss://myfs@myaccount.dfs.core.windows.net/dir/a.parquet, next",
            "s3://bucket/key (https://h.example:443/p/q)",
            "https://h.example",
            "https://",
        ] {
            assert_eq!(redact_url_query_values(text), text);
        }
    }

    #[test]
    fn test_text_that_only_looks_like_a_url_is_unchanged() {
        for text in [
            "Unexpected (persistent) at stat => send http request",
            "path: dir/a.parquet?x=1&sig=not-a-url",
            "key=value&sig=no-scheme-separator",
            "http:/h.example/p?sig=one-slash",
            "ratio 1:2, list [a, b]",
            "",
        ] {
            assert_eq!(redact_url_query_values(text), text);
        }
        assert_eq!(
            redact_url_query_values("weird :// h?sig=after-a-space"),
            "weird :// h?sig=after-a-space"
        );
        assert_eq!(
            redact_url_query_values("bare ://h.example/p?sig=s1"),
            "bare ://h.example/p?sig=REDACTED"
        );
    }

    #[test]
    fn test_a_nested_url_in_a_value_is_redacted_with_the_value() {
        assert_eq!(
            redact_url_query_values("https://a.example/?redirect=https://b.example/?sv=1&sig=s1"),
            "https://a.example/?redirect=REDACTED&sig=REDACTED"
        );
    }

    #[test]
    fn test_non_ascii_text_is_kept_and_never_split_inside_a_character() {
        assert_eq!(
            redact_url_query_values("é https://h.example/ü/ß?sig=ñ秘密&sv=ü\u{a0}ü"),
            "é https://h.example/ü/ß?sig=REDACTED&sv=ü\u{a0}ü"
        );
    }

    #[test]
    fn test_redaction_is_idempotent() {
        let once = redact_url_query_values(
            "x (https://h.example/p?action=a&sv=1&sig=s1#f), y https://h.example/?k",
        );
        assert_eq!(redact_url_query_values(&once), once);
    }

    #[derive(Debug)]
    struct Level {
        text: String,
        source: Option<Box<Level>>,
    }

    impl Display for Level {
        fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
            f.write_str(&self.text)
        }
    }

    impl StdError for Level {
        fn source(&self) -> Option<&(dyn StdError + 'static)> {
            self.source
                .as_deref()
                .map(|source| source as &(dyn StdError + 'static))
        }
    }

    fn chain_of(depth: usize) -> Level {
        let mut level = Level {
            text: format!("level {} https://h.example/p?sig=s{}", depth - 1, depth - 1),
            source: None,
        };
        for index in (0..depth - 1).rev() {
            level = Level {
                text: format!("level {index} https://h.example/p?sig=s{index}"),
                source: Some(Box::new(level)),
            };
        }
        level
    }

    #[test]
    fn test_redacted_error_keeps_one_redacted_level_per_source() {
        let original = chain_of(3);
        let redacted = RedactedError::new(&original);

        assert_eq!(error_chain_texts(&redacted), vec![
            "level 0 https://h.example/p?sig=REDACTED",
            "level 1 https://h.example/p?sig=REDACTED",
            "level 2 https://h.example/p?sig=REDACTED",
        ]);
        let expected: Vec<String> = error_chain_texts(&original)
            .iter()
            .map(|text| redact_url_query_values(text))
            .collect();
        assert_eq!(error_chain_texts(&redacted), expected);
        let debug = format!("{redacted:?} {redacted:#?}");
        assert!(debug.contains("sig=REDACTED"), "{debug}");
        assert!(!debug.contains("sig=s"), "{debug}");
    }

    #[test]
    fn test_redacted_error_stops_at_sixteen_levels() {
        let original = chain_of(20);
        let redacted = RedactedError::new(&original);

        let texts = error_chain_texts(&redacted);
        assert_eq!(texts.len(), 16);
        assert_eq!(
            texts.last().map(String::as_str),
            Some("level 15 https://h.example/p?sig=REDACTED")
        );
        assert_eq!(
            error_chain_texts(&RedactedError::new(&chain_of(16))).len(),
            16
        );
    }

    const SAS_URL: &str = "https://myaccount.dfs.core.windows.net/myfs/a.parquet?action=getStatus&sv=2024-01-01&sig=s1";

    fn send_failure() -> opendal::Error {
        let transport = anyhow::anyhow!("tcp connect error: Connection refused")
            .context(format!("error sending request for url ({SAS_URL})"));
        opendal::Error::new(opendal::ErrorKind::Unexpected, "send http request")
            .with_operation("http_util::Client::send")
            .with_context("url", SAS_URL)
            .with_context("service", "azdls")
            .set_persistent()
            .set_source(transport)
    }

    fn without_backtrace(text: &str) -> &str {
        text.split("\nBacktrace:").next().unwrap_or_default()
    }

    #[test]
    fn test_converted_error_renders_as_the_original_with_only_query_values_redacted() {
        let original = iceberg::Error::new(
            iceberg::ErrorKind::Unexpected,
            "Failure in doing io operation",
        )
        .with_source(send_failure());
        let converted = from_opendal_error(send_failure());

        let original_display = format!("{original}");
        let original_debug = format!("{original:?}");
        assert!(original_display.contains("sig=s1"), "{original_display}");
        assert_eq!(
            format!("{converted}"),
            redact_url_query_values(&original_display)
        );
        assert_eq!(
            without_backtrace(&format!("{converted:?}")),
            redact_url_query_values(without_backtrace(&original_debug))
        );
        assert_eq!(
            error_chain_texts(&converted).len(),
            error_chain_texts(&original).len()
        );
        assert_eq!(error_chain_texts(&converted).len(), 4);
    }

    const LOCATION_SECRET: &str = "LocationSecret";

    #[test]
    fn test_a_location_password_is_redacted_whatever_characters_it_holds() {
        for password_tail in [
            "\"", " ", "<", ">", "\t", "\n", "/", "?", "#", "@", ":", "%2F", "\u{a0}",
        ] {
            let location = format!(
                "abfs://myfs:Pass{password_tail}{LOCATION_SECRET}@myaccount.dfs.core.windows.net/../otherfs/a.parquet"
            );
            assert_eq!(
                redacted_location(&location),
                "abfs://myfs:REDACTED@myaccount.dfs.core.windows.net/../otherfs/a.parquet",
                "{location:?}"
            );
        }
    }

    #[test]
    fn test_a_location_query_value_and_fragment_are_redacted_whatever_characters_they_hold() {
        for tail in [
            "\"", " ", "<", ">", "\t", "\n", "@", "\u{a0}", ")", ",", ":",
        ] {
            let query = format!("gs://bucket/a.parquet?sig=Sig{tail}{LOCATION_SECRET}");
            assert_eq!(
                redacted_location(&query),
                "gs://bucket/a.parquet?sig=REDACTED",
                "{query:?}"
            );
            let fragment = format!("gs://bucket/a.parquet#frag{tail}{LOCATION_SECRET}");
            assert_eq!(
                redacted_location(&fragment),
                "gs://bucket/a.parquet#REDACTED",
                "{fragment:?}"
            );
        }
    }

    #[test]
    fn test_a_location_without_secrets_is_rendered_unchanged_except_for_encoded_terminators() {
        for (location, rendered) in [
            (
                "abfss://myfs@myaccount.dfs.core.windows.net/dir/a.parquet",
                "abfss://myfs@myaccount.dfs.core.windows.net/dir/a.parquet",
            ),
            ("s3://bucket/a:b@c/d.parquet", "s3://bucket/a:b@c/d.parquet"),
            (
                "abfss://myfs@myaccount.dfs.core.windows.net:443/a@b",
                "abfss://myfs@myaccount.dfs.core.windows.net:443/a@b",
            ),
            ("s3://bucket/dir/?prefix=a", "s3://bucket/dir/?prefix=a"),
            ("s3://bucket/dir/#", "s3://bucket/dir/#"),
            (
                "abfss://..\t@myaccount.dfs.core.windows.net/a b\"<c>.parquet",
                "abfss://..%09@myaccount.dfs.core.windows.net/a%20b%22%3Cc%3E.parquet",
            ),
            ("gs://bucket/a\u{a0}b", "gs://bucket/a%C2%A0b"),
        ] {
            assert_eq!(redacted_location(location), rendered, "{location:?}");
        }
    }

    #[test]
    fn test_a_location_user_without_password_is_kept_and_a_query_name_is_kept() {
        assert_eq!(
            redacted_location("abfss://myfs@host/a?sig=x&sv=2024-01-01&BareSecret#f"),
            "abfss://myfs@host/a?sig=REDACTED&sv=2024-01-01&REDACTED#REDACTED"
        );
        assert_eq!(
            redacted_location("gs://u:pw@bucket/k"),
            "gs://u:REDACTED@bucket/k"
        );
    }

    #[test]
    fn test_a_location_user_and_query_names_keep_their_terminators_encoded() {
        assert_eq!(
            redacted_location("s3://u\"s er:pw@bucket/k"),
            "s3://u%22s%20er:REDACTED@bucket/k"
        );
        assert_eq!(
            redacted_location("s3://bucket/k?na me=v&sv=a b<c>"),
            "s3://bucket/k?na%20me=REDACTED&sv=a%20b%3Cc%3E"
        );
    }
}

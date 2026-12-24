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

use repark_iceberg_error::{Error, ErrorKind, Result};

use crate::redact::redacted_location;

pub(crate) const S3_SCHEME_ALIASES: [&str; 3] = ["s3", "s3a", "s3n"];

const URL_DOT_SEGMENTS: [&str; 6] = [".", "%2e", "..", ".%2e", "%2e.", "%2e%2e"];

const KEY_DOT_SEGMENTS: [&str; 2] = [".", ".."];

const AWS_DEFAULT_ENDPOINT: &str = "https://s3.amazonaws.com";

pub(crate) fn normalize_key(relative_path: &str) -> String {
    let path = relative_path.trim().trim_start_matches('/');
    if path.is_empty() {
        return String::new();
    }
    let mut key = path
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect::<Vec<_>>()
        .join("/");
    if path.ends_with('/') {
        key.push('/');
    }
    key
}

fn is_url_dot_segment(segment: &str) -> bool {
    URL_DOT_SEGMENTS
        .iter()
        .any(|dot_segment| segment.eq_ignore_ascii_case(dot_segment))
}

fn key_dot_segment(relative_path: &str) -> Option<String> {
    normalize_key(relative_path)
        .split('/')
        .find(|segment| KEY_DOT_SEGMENTS.contains(segment))
        .map(str::to_string)
}

fn dot_segment_error(location: &str, segment: &str) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!(
            "Location {} has the dot segment {segment:?} in its request path. The HTTP client \
             resolves dot segments, so the request goes to a different path.",
            redacted_location(location)
        ),
    )
}

pub(crate) fn reject_key_dot_segments(location: &str, relative_path: &str) -> Result<()> {
    match key_dot_segment(relative_path) {
        Some(segment) => Err(dot_segment_error(location, &segment)),
        None => Ok(()),
    }
}

pub(crate) fn reject_dot_segments(location: &str, bucket: &str, relative_path: &str) -> Result<()> {
    if is_url_dot_segment(bucket) {
        return Err(dot_segment_error(location, bucket));
    }
    reject_key_dot_segments(location, relative_path)
}

fn location_bucket(location: &str) -> Result<String> {
    let url = url::Url::parse(location).map_err(|error| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("Invalid s3 url: {}: {error}", redacted_location(location)),
        )
    })?;
    url.host_str().map(str::to_string).ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Invalid s3 url: {}, missing bucket",
                redacted_location(location)
            ),
        )
    })
}

pub(crate) fn scheme_relative_path<'a>(path: &'a str, bucket: &str) -> Option<&'a str> {
    for scheme in S3_SCHEME_ALIASES {
        let prefix = format!("{scheme}://{bucket}");
        if let Some(rest) = path.strip_prefix(&prefix) {
            if rest.is_empty() {
                return Some("");
            }
            if let Some(key) = rest.strip_prefix('/') {
                return Some(key);
            }
        }
    }
    None
}

pub(crate) fn s3_relative_path<'a>(path: &'a str, bucket: &str) -> Result<Option<&'a str>> {
    let Some(relative_path) = scheme_relative_path(path, bucket) else {
        return Ok(None);
    };
    reject_dot_segments(path, bucket, relative_path)?;
    Ok(Some(relative_path))
}

pub(crate) fn s3_resolve<'a>(
    location: &'a str,
    configured_scheme: &str,
) -> Result<(String, &'a str)> {
    let bucket = location_bucket(location)?;
    let Some(relative_path) = s3_relative_path(location, &bucket)? else {
        let accepted = S3_SCHEME_ALIASES
            .iter()
            .map(|&scheme| format!("{scheme}://{bucket}"))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Invalid s3 url: {}, should be one of [{accepted}] or a path under it (storage \
                 configured for scheme {configured_scheme})",
                redacted_location(location)
            ),
        ));
    };
    Ok((bucket, relative_path))
}

pub(crate) fn join_list_location(base: &str, entry_path: &str) -> String {
    if base.ends_with('/') || entry_path.starts_with('/') {
        format!("{base}{entry_path}")
    } else {
        format!("{base}/{entry_path}")
    }
}

pub(crate) fn without_user_info(endpoint: &str) -> String {
    let Some((scheme, rest)) = endpoint.split_once("://") else {
        return endpoint.to_string();
    };
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(authority_end);
    match authority.rsplit_once('@') {
        Some((_, host)) => format!("{scheme}://{host}{tail}"),
        None => endpoint.to_string(),
    }
}

pub(crate) fn bucket_endpoint(
    endpoint: Option<&str>,
    bucket: &str,
    region: &str,
    virtual_host_style: bool,
) -> String {
    let mut endpoint = match endpoint {
        Some(endpoint) if endpoint.starts_with("http") => endpoint.to_string(),
        Some(endpoint) => format!("https://{endpoint}"),
        None => AWS_DEFAULT_ENDPOINT.to_string(),
    };
    endpoint = endpoint.replace(&format!("//{bucket}."), "//");
    if let Ok(url) = url::Url::parse(&endpoint) {
        endpoint = url.to_string().trim_end_matches('/').to_string();
    }
    if endpoint == AWS_DEFAULT_ENDPOINT {
        endpoint = format!("https://s3.{region}.amazonaws.com");
    }
    if virtual_host_style {
        endpoint.replace("//", &format!("//{bucket}."))
    } else {
        format!("{endpoint}/{bucket}")
    }
}

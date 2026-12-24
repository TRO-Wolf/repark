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

use super::*;

/// Parse parity with Java `IsolationLevel.fromName`: case-insensitive accept, and a LOUD
/// `"Invalid isolation level: <name>"` on an unknown name, never a silent default.
///
/// MUTATION: make the parse default instead of erroring and this test goes RED.
#[test]
fn test_isolation_level_parse_java_parity() {
    for accepted in ["serializable", "SERIALIZABLE", "Serializable"] {
        assert_eq!(
            IsolationLevel::parse(accepted).expect("parse serializable spelling"),
            IsolationLevel::Serializable,
            "'{accepted}' must parse as serializable"
        );
    }
    for accepted in ["snapshot", "SNAPSHOT", "Snapshot"] {
        assert_eq!(
            IsolationLevel::parse(accepted).expect("parse snapshot spelling"),
            IsolationLevel::Snapshot,
            "'{accepted}' must parse as snapshot"
        );
    }

    // An unknown name fails loud, carrying Java's message shape and the offending name.
    let err = IsolationLevel::parse("read-committed")
        .expect_err("an unknown isolation level must fail loud, not default");
    assert!(
        err.to_string()
            .contains("Invalid isolation level: read-committed"),
        "error must carry Java's message + the offending name, got: {err}"
    );
    // Java cannot disable row-level validation, so 'none' is not a row-level isolation level.
    assert!(
        IsolationLevel::parse("none").is_err(),
        "'none' must be rejected for row-level operations"
    );
}

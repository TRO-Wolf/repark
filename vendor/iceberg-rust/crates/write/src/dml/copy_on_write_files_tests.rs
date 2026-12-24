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

use std::sync::Arc;

use super::*;

fn poisoned() -> RewrittenFiles {
    let files = Arc::new(RewrittenFiles::default());
    let holder = Arc::clone(&files);
    let _ = std::thread::spawn(move || {
        let _guard = holder.0.lock();
        panic!("poison-the-collector");
    })
    .join();
    Arc::try_unwrap(files).expect("one owner")
}

#[test]
fn a_poisoned_collector_aborts_the_rewrite() {
    for error in [
        poisoned().add(0, Vec::new()).expect_err("add"),
        poisoned().take().expect_err("take"),
    ] {
        assert!(
            matches!(
                &error,
                DmlError::Aborted(text) if text == "the copy-on-write file collector lock was poisoned"
            ),
            "{error}"
        );
    }
}

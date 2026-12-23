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

use repark_iceberg_io::MemoryStorageFactory;

use super::*;

#[tokio::test]
async fn a_change_prepared_for_a_dropped_table_is_refused_by_the_next_table_of_its_name() {
    for (naming, refused) in [(Some("hadoop"), true), (None, false)] {
        let catalog = load_catalog_with(
            Arc::new(MemoryStorageFactory),
            "memory:///warehouse",
            naming,
        )
        .await
        .expect("load");
        let first = create(&catalog, HashMap::new()).await.expect("create");
        let tx = Transaction::new(&first);
        let tx = tx
            .update_table_properties()
            .set("k".to_string(), "late".to_string())
            .apply(tx)
            .expect("apply");
        catalog.drop_table(&ident()).await.expect("drop");
        let second = create(&catalog, HashMap::new())
            .await
            .expect("create again");
        assert_ne!(first.metadata().uuid(), second.metadata().uuid());

        let committed = tx.commit(&catalog).await;
        let current = catalog.load_table(&ident()).await.expect("load");
        assert_eq!(current.metadata().uuid(), second.metadata().uuid());
        if refused {
            let error = committed.expect_err("another table");
            assert_eq!(error.kind(), ErrorKind::DataInvalid);
            assert!(!error.retryable());
            assert!(
                error.message().contains("Table UUID does not match"),
                "{error}"
            );
            assert_eq!(location(&current), location(&second));
        } else {
            committed.expect("the other naming keeps its behaviour");
        }
    }
}

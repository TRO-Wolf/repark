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

use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use futures::{StreamExt, TryStreamExt};
use repark_iceberg_format::spec::ManifestContentType;
use repark_iceberg_read::arrow::ArrowReaderBuilder;
use repark_iceberg_read::scan::{FileScanTask, FileScanTaskStream};

use super::WINDOW_PER_RUNNING_MANIFEST;
use super::fixture::{digest, drain, filters, generate, plan, stream};
use crate::scan::tests::TableTestFixture;

const LIMITS: [usize; 4] = [2, 4, 16, 1000];
const PATIENCE: Duration = Duration::from_secs(60);

async fn alive_tasks_settle(baseline: usize) -> usize {
    let metrics = tokio::runtime::Handle::current().metrics();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let alive = metrics.num_alive_tasks();
        if alive <= baseline || Instant::now() >= deadline {
            return alive;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn within<T>(what: &str, work: impl std::future::Future<Output = T>) -> T {
    match tokio::time::timeout(PATIENCE, work).await {
        Ok(value) => value,
        Err(_) => panic!("{what} did not finish within {PATIENCE:?}"),
    }
}

fn data_manifest_of(task: &FileScanTask) -> Option<usize> {
    let name = task.data_file_path().rsplit('/').next()?;
    name.strip_prefix('m')?.split('-').next()?.parse().ok()
}

async fn generated_plans_are_equal_at_every_limit(seeds: std::ops::Range<u64>) {
    let mut cases = 0;
    let mut with_deletes = 0;
    let mut empty = 0;
    let mut tasks_seen = 0;
    for seed in seeds.clone() {
        let generated = generate(seed).await;
        for (name, filter) in filters() {
            let (table, _) = generated.table();
            let serial = within("the plan at limit 1", plan(&table, 1, filter.as_ref()))
                .await
                .unwrap_or_else(|error| panic!("seed {seed} filter {name}: {error}"));
            let recorded = RECORDED
                .iter()
                .find(|(s, f, _)| *s == seed && *f == name)
                .map(|(_, _, recorded)| *recorded);
            assert_eq!(
                Some(digest(&generated.location, &serial).as_str()),
                recorded,
                "seed {seed} filter {name}: the plan at limit 1 differs from the base planner"
            );
            for limit in LIMITS {
                let (table, _) = generated.table();
                let parallel = within("a parallel plan", plan(&table, limit, filter.as_ref()))
                    .await
                    .unwrap_or_else(|error| {
                        panic!("seed {seed} filter {name} limit {limit}: {error}")
                    });
                assert_eq!(
                    parallel, serial,
                    "seed {seed} filter {name}: limit {limit} differs from limit 1"
                );
            }
            cases += 1;
            tasks_seen += serial.len();
            with_deletes += usize::from(serial.iter().any(|task| !task.deletes.is_empty()));
            empty += usize::from(serial.is_empty());
        }
    }
    assert_eq!(cases, (seeds.end - seeds.start) as usize * filters().len());
    assert!(
        with_deletes >= 5,
        "only {with_deletes} cases attach deletes"
    );
    assert!(empty >= 10, "only {empty} cases plan no task");
    assert!(tasks_seen >= 1000, "only {tasks_seen} tasks in all cases");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_plans_of_seeds_0_to_9_are_equal_at_every_limit() {
    generated_plans_are_equal_at_every_limit(0..10).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_plans_of_seeds_10_to_19_are_equal_at_every_limit() {
    generated_plans_are_equal_at_every_limit(10..20).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_plans_of_seeds_20_to_29_are_equal_at_every_limit() {
    generated_plans_are_equal_at_every_limit(20..30).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_stream_keeps_the_serial_order_when_reads_finish_in_reverse() {
    for seed in [0, 4, 6] {
        let generated = generate(seed).await;
        let (table, _) = generated.table();
        let serial = plan(&table, 1, None)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let order = generated.planning_order();
        let (table, faults) = generated.table();
        for (position, path) in order.iter().enumerate() {
            faults.delay(
                path,
                Duration::from_millis(2 * (order.len() - position) as u64),
            );
        }
        let reversed = within("the delayed plan", plan(&table, 16, None))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            reversed, serial,
            "seed {seed}: the order followed the reads"
        );
    }
}

async fn one_error_at_every_position(seed: u64, corrupt: bool) {
    let generated = generate(seed).await;
    let order = generated.planning_order();
    assert!(
        order.len() >= 5,
        "seed {seed} has only {} manifests",
        order.len()
    );
    let deletes = generated
        .manifests
        .iter()
        .filter(|manifest| manifest.content == ManifestContentType::Deletes)
        .count();
    for (position, path) in order.iter().enumerate() {
        let mut outcomes = Vec::new();
        for limit in [1, 4, 1000] {
            let (table, faults) = generated.table();
            if corrupt {
                faults.corrupt(path);
            } else {
                faults.fail_read(path);
            }
            let baseline = tokio::runtime::Handle::current()
                .metrics()
                .num_alive_tasks();
            let items = within("a failing plan", async {
                drain(
                    stream(&table, limit, None)
                        .await
                        .unwrap_or_else(|error| panic!("{error}")),
                )
                .await
            })
            .await;
            let errors: Vec<String> = items
                .iter()
                .filter_map(|item| item.as_ref().err().map(ToString::to_string))
                .collect();
            assert_eq!(
                errors.len(),
                1,
                "position {position} limit {limit}: {errors:?}"
            );
            assert!(
                items.last().is_some_and(Result::is_err),
                "the error is not last"
            );
            let tasks: Vec<FileScanTask> = items.into_iter().filter_map(Result::ok).collect();
            if position < deletes {
                assert!(
                    tasks.is_empty(),
                    "a task was planned without a complete delete index"
                );
            }
            let alive = alive_tasks_settle(baseline).await;
            assert!(
                alive <= baseline,
                "position {position} limit {limit}: {alive} tasks alive, {baseline} before"
            );
            outcomes.push((limit, tasks, errors));
        }
        let (_, serial_tasks, serial_errors) = &outcomes[0];
        for (limit, tasks, errors) in &outcomes[1..] {
            assert_eq!(
                tasks, serial_tasks,
                "position {position} limit {limit}: other tasks"
            );
            assert_eq!(
                errors, serial_errors,
                "position {position} limit {limit}: other error"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_read_at_every_manifest_position_ends_with_one_error() {
    one_error_at_every_position(0, false).await;
    one_error_at_every_position(4, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_decode_at_every_manifest_position_ends_with_one_error() {
    one_error_at_every_position(0, true).await;
    one_error_at_every_position(10, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_failures_report_the_first_in_manifest_order() {
    let generated = generate(0).await;
    let order = generated.planning_order();
    let (early, late) = (
        order[order.len() / 3].clone(),
        order[2 * order.len() / 3].clone(),
    );
    let (table, faults) = generated.table();
    faults.fail_read(&late);
    faults.fail_read(&early);
    faults.delay(&early, Duration::from_millis(200));
    let items = within("a plan with two failures", async {
        drain(
            stream(&table, 16, None)
                .await
                .unwrap_or_else(|error| panic!("{error}")),
        )
        .await
    })
    .await;
    let errors: Vec<String> = items
        .iter()
        .filter_map(|item| item.as_ref().err().map(ToString::to_string))
        .collect();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].contains(&early),
        "{} does not name {early}",
        errors[0]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_delete_manifest_plans_no_task() {
    for seed in [0, 4, 6, 12] {
        let generated = generate(seed).await;
        let deletes: Vec<String> = generated
            .manifests
            .iter()
            .filter(|manifest| manifest.content == ManifestContentType::Deletes)
            .map(|manifest| manifest.manifest_path.clone())
            .collect();
        for path in &deletes {
            for limit in [2, 16] {
                let (table, faults) = generated.table();
                faults.fail_read(path);
                let items = within("a plan with a failed delete manifest", async {
                    drain(
                        stream(&table, limit, None)
                            .await
                            .unwrap_or_else(|error| panic!("{error}")),
                    )
                    .await
                })
                .await;
                assert_eq!(items.len(), 1, "seed {seed}: tasks came before the error");
                assert!(items[0].is_err());
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn data_tasks_wait_for_a_slow_delete_index() {
    for seed in [0, 4, 6] {
        let generated = generate(seed).await;
        let (table, _) = generated.table();
        let serial = plan(&table, 1, None)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        for limit in [1, 2, 3, 16] {
            let (table, faults) = generated.table();
            for manifest in &generated.manifests {
                if manifest.content == ManifestContentType::Deletes {
                    faults.delay(&manifest.manifest_path, Duration::from_millis(150));
                }
            }
            let slow = within("the plan with slow deletes", plan(&table, limit, None))
                .await
                .unwrap_or_else(|error| panic!("{error}"));
            assert_eq!(slow, serial, "seed {seed} limit {limit}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_the_stream_stops_the_storage_calls() {
    let generated = generate(0).await;
    let order = generated.planning_order();
    for taken in [0, 1, 3] {
        let (table, faults) = generated.table();
        for path in &order {
            faults.delay(path, Duration::from_millis(20));
        }
        let baseline = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks();
        let mut tasks = stream(&table, 4, None)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        for _ in 0..taken {
            within("a task", tasks.try_next())
                .await
                .unwrap_or_else(|error| panic!("{error}"))
                .unwrap_or_else(|| panic!("the table has fewer than {taken} tasks"));
        }
        drop(tasks);
        let at_drop = faults.calls();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let settled = faults.calls();
        assert!(
            settled <= at_drop + 4,
            "{} storage calls started after the drop, more than the jobs already running",
            settled - at_drop
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            faults.calls(),
            settled,
            "storage calls went on after the drop"
        );
        let alive = alive_tasks_settle(baseline).await;
        assert!(
            alive <= baseline,
            "{alive} tasks alive after the drop, {baseline} before"
        );
        if taken == 0 {
            assert_eq!(
                at_drop, 1,
                "only the manifest list is read before the first poll"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_consumer_holds_planning_to_the_window() {
    let generated = generate(0).await;
    let order = generated.planning_order();
    for limit in [1, 3] {
        let window = limit * WINDOW_PER_RUNNING_MANIFEST;
        let (table, faults) = generated.table();
        let mut tasks = stream(&table, limit, None)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let first = within("the first task", tasks.try_next())
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .unwrap_or_else(|| panic!("the table has no task"));
        tokio::time::sleep(Duration::from_millis(300)).await;
        let manifest = data_manifest_of(&first)
            .and_then(|number| generated.data_paths.get(number))
            .and_then(|path| order.iter().position(|listed| listed == path))
            .unwrap_or_else(|| panic!("no manifest for {first:?}"));
        let manifest_reads = faults.started().len().saturating_sub(1);
        assert!(
            manifest_reads <= manifest + 1 + window,
            "limit {limit}: {manifest_reads} manifests read while the consumer held the first \
             task, which comes from position {manifest}"
        );
        assert!(
            manifest_reads < order.len(),
            "limit {limit}: the whole table was read"
        );
        drop(tasks);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_more_manifests_than_the_limit_are_read_at_once() {
    let generated = generate(0).await;
    let order = generated.planning_order();
    for limit in [1, 2, 3, 8] {
        let (table, faults) = generated.table();
        for path in &order {
            faults.delay(path, Duration::from_millis(20));
        }
        let (serial_table, _) = generated.table();
        let serial = plan(&serial_table, 1, None)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let planned = within("a plan with slow reads", plan(&table, limit, None))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(planned, serial, "limit {limit}");
        assert_eq!(
            faults.most_inside(),
            limit as u64,
            "limit {limit}: the most manifests read at once"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_largest_limit_plans_as_limit_one() {
    for seed in [0, 4, 6] {
        let generated = generate(seed).await;
        let (table, _) = generated.table();
        let serial = plan(&table, 1, None)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let widest = within(
            "a plan at the largest limit",
            plan(&table, usize::MAX, None),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(widest, serial, "seed {seed}");
    }
}

async fn rows(file_io: repark_iceberg_io::FileIO, tasks: Vec<FileScanTask>) -> Vec<Vec<String>> {
    let stream: FileScanTaskStream = Box::pin(futures::stream::iter(tasks.into_iter().map(Ok)));
    let batches: Vec<RecordBatch> = ArrowReaderBuilder::new(file_io)
        .build()
        .read(stream)
        .unwrap_or_else(|error| panic!("{error}"))
        .try_collect()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let options = FormatOptions::default();
    let mut rendered = Vec::new();
    for batch in &batches {
        let columns: Vec<ArrayFormatter<'_>> = batch
            .columns()
            .iter()
            .map(|column| ArrayFormatter::try_new(column.as_ref(), &options))
            .collect::<std::result::Result<_, _>>()
            .unwrap_or_else(|error| panic!("{error}"));
        for row in 0..batch.num_rows() {
            rendered.push(
                columns
                    .iter()
                    .map(|column| column.value(row).to_string())
                    .collect(),
            );
        }
    }
    rendered
}

fn without_fields_serde_drops(task: &FileScanTask) -> FileScanTask {
    FileScanTask {
        file_record_count: None,
        partition: None,
        partition_spec: None,
        name_mapping: None,
        ..task.clone()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_task_planned_in_parallel_round_trips_through_serde() {
    let mut fixture = TableTestFixture::new();
    fixture.setup_manifest_files().await;
    let mut plans = Vec::new();
    for limit in [1, 4] {
        let planned: Vec<FileScanTask> = fixture
            .table
            .scan()
            .with_concurrency_limit(limit)
            .build()
            .unwrap_or_else(|error| panic!("{error}"))
            .plan_files()
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .try_collect()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        plans.push(planned);
    }
    let parallel = plans.pop().unwrap_or_default();
    assert_eq!(Some(&parallel), plans.first());
    assert!(!parallel.is_empty());
    let sendable: Vec<FileScanTask> = parallel.iter().map(without_fields_serde_drops).collect();
    let shipped: Vec<FileScanTask> = sendable
        .iter()
        .map(|task| {
            let json = serde_json::to_string(task).unwrap_or_else(|error| panic!("{error}"));
            serde_json::from_str(&json).unwrap_or_else(|error| panic!("{error}"))
        })
        .collect();
    assert_eq!(shipped, sendable);
    let here = rows(fixture.table.file_io().clone(), parallel).await;
    let there = rows(fixture.table.file_io().clone(), shipped).await;
    assert!(!here.is_empty());
    assert_eq!(there, here);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_manifest_and_no_manifest_plan_as_before() {
    let generated = generate(2).await;
    assert_eq!(generated.manifests.len(), 1);
    let (table, _) = generated.table();
    let serial = plan(&table, 1, None)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    for limit in LIMITS {
        let (table, _) = generated.table();
        assert_eq!(
            plan(&table, limit, None)
                .await
                .unwrap_or_else(|error| panic!("{error}")),
            serial
        );
    }
    let fixture = TableTestFixture::new_empty();
    let tasks: Vec<FileScanTask> = fixture
        .table
        .scan()
        .build()
        .unwrap_or_else(|error| panic!("{error}"))
        .plan_files()
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|item| item.unwrap_or_else(|error| panic!("{error}")))
        .collect();
    assert!(tasks.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ended_stream_stays_ended() {
    let generated = generate(3).await;
    for fail in [false, true] {
        let (table, faults) = generated.table();
        if fail {
            faults.fail_read(&generated.planning_order()[1]);
        }
        let mut tasks = stream(&table, 4, None)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        while within("the stream", tasks.next()).await.is_some() {}
        for _ in 0..3 {
            assert!(tasks.next().await.is_none());
        }
    }
}

const RECORDED: &[(u64, &str, &str)] = &[
    (0, "all", "247:7729a7155bdf6333"),
    (0, "partition", "52:b8be09bd79052936"),
    (0, "bounds", "66:475127af68e14e0e"),
    (0, "mixed", "76:f574a657e1726fb0"),
    (0, "prunes_files", "0:cbf29ce484222325"),
    (0, "prunes_manifests", "0:cbf29ce484222325"),
    (1, "all", "0:cbf29ce484222325"),
    (1, "partition", "0:cbf29ce484222325"),
    (1, "bounds", "0:cbf29ce484222325"),
    (1, "mixed", "0:cbf29ce484222325"),
    (1, "prunes_files", "0:cbf29ce484222325"),
    (1, "prunes_manifests", "0:cbf29ce484222325"),
    (2, "all", "10:13567e73e7e82ae2"),
    (2, "partition", "4:c510cdbd5518c0ba"),
    (2, "bounds", "1:c3d6a3dab4a78a68"),
    (2, "mixed", "2:7f4bf025e6377062"),
    (2, "prunes_files", "0:cbf29ce484222325"),
    (2, "prunes_manifests", "0:cbf29ce484222325"),
    (3, "all", "65:2dcf5111d042041e"),
    (3, "partition", "28:64621b32cef860cc"),
    (3, "bounds", "22:3370b9f0ee1e8eae"),
    (3, "mixed", "0:cbf29ce484222325"),
    (3, "prunes_files", "0:cbf29ce484222325"),
    (3, "prunes_manifests", "0:cbf29ce484222325"),
    (4, "all", "84:314999017a8e8ed0"),
    (4, "partition", "11:79d8e85adde15b58"),
    (4, "bounds", "23:6577119d6f907c9e"),
    (4, "mixed", "34:5ae50c578d7349e7"),
    (4, "prunes_files", "0:cbf29ce484222325"),
    (4, "prunes_manifests", "0:cbf29ce484222325"),
    (5, "all", "166:b3f692ca9dc78008"),
    (5, "partition", "25:f6ba7a1dc2292c46"),
    (5, "bounds", "46:f6edc963027eecf8"),
    (5, "mixed", "62:9a79a1843e59762e"),
    (5, "prunes_files", "0:cbf29ce484222325"),
    (5, "prunes_manifests", "0:cbf29ce484222325"),
    (6, "all", "365:22f40c00719581eb"),
    (6, "partition", "73:9b9e74e9ec51f845"),
    (6, "bounds", "122:3f71ccc88b0da9cf"),
    (6, "mixed", "110:f8e179d5c6543bf3"),
    (6, "prunes_files", "0:cbf29ce484222325"),
    (6, "prunes_manifests", "0:cbf29ce484222325"),
    (7, "all", "0:cbf29ce484222325"),
    (7, "partition", "0:cbf29ce484222325"),
    (7, "bounds", "0:cbf29ce484222325"),
    (7, "mixed", "0:cbf29ce484222325"),
    (7, "prunes_files", "0:cbf29ce484222325"),
    (7, "prunes_manifests", "0:cbf29ce484222325"),
    (8, "all", "9:76b829fcb7e10618"),
    (8, "partition", "2:e412c7a36734ddea"),
    (8, "bounds", "2:1294fa28d653381e"),
    (8, "mixed", "4:30f2c2553b7c650c"),
    (8, "prunes_files", "0:cbf29ce484222325"),
    (8, "prunes_manifests", "0:cbf29ce484222325"),
    (9, "all", "101:8214530f043c09ad"),
    (9, "partition", "53:f8b25a18b30157a3"),
    (9, "bounds", "35:52a1a70cdccb62ef"),
    (9, "mixed", "0:cbf29ce484222325"),
    (9, "prunes_files", "0:cbf29ce484222325"),
    (9, "prunes_manifests", "0:cbf29ce484222325"),
    (10, "all", "228:07f8c889c6ad0ae2"),
    (10, "partition", "34:2b67bcffcd112d51"),
    (10, "bounds", "65:aace53f3c0b373ef"),
    (10, "mixed", "84:ac2e20af32858a1e"),
    (10, "prunes_files", "0:cbf29ce484222325"),
    (10, "prunes_manifests", "0:cbf29ce484222325"),
    (11, "all", "146:0658f6c8f29d818c"),
    (11, "partition", "22:540698620c8f1211"),
    (11, "bounds", "51:4d4aec47118d4d87"),
    (11, "mixed", "55:27b61fe99c5316b8"),
    (11, "prunes_files", "0:cbf29ce484222325"),
    (11, "prunes_manifests", "0:cbf29ce484222325"),
    (12, "all", "334:62dfdd9f6236553c"),
    (12, "partition", "58:29d1d23e6bacda94"),
    (12, "bounds", "115:ca9572ac76a011b8"),
    (12, "mixed", "109:f9678dcf7882aa1b"),
    (12, "prunes_files", "0:cbf29ce484222325"),
    (12, "prunes_manifests", "0:cbf29ce484222325"),
    (13, "all", "0:cbf29ce484222325"),
    (13, "partition", "0:cbf29ce484222325"),
    (13, "bounds", "0:cbf29ce484222325"),
    (13, "mixed", "0:cbf29ce484222325"),
    (13, "prunes_files", "0:cbf29ce484222325"),
    (13, "prunes_manifests", "0:cbf29ce484222325"),
    (14, "all", "14:b95773bc574b0ea2"),
    (14, "partition", "4:d45c9249a6144575"),
    (14, "bounds", "4:61aa786ced8f02f4"),
    (14, "mixed", "5:48fe9a0f06a59a4c"),
    (14, "prunes_files", "0:cbf29ce484222325"),
    (14, "prunes_manifests", "0:cbf29ce484222325"),
    (15, "all", "111:36c94f1636aac117"),
    (15, "partition", "55:917172c62401c88a"),
    (15, "bounds", "31:b15cf722723a833d"),
    (15, "mixed", "0:cbf29ce484222325"),
    (15, "prunes_files", "0:cbf29ce484222325"),
    (15, "prunes_manifests", "0:cbf29ce484222325"),
    (16, "all", "86:4c6533fe7fde6382"),
    (16, "partition", "18:9567c2969e9bdd15"),
    (16, "bounds", "23:bdbb1ed6f5082d71"),
    (16, "mixed", "31:a4d834dc732f426a"),
    (16, "prunes_files", "0:cbf29ce484222325"),
    (16, "prunes_manifests", "0:cbf29ce484222325"),
    (17, "all", "148:9f2d9401ce5a93f0"),
    (17, "partition", "22:d43e85651574c79b"),
    (17, "bounds", "56:f9d24853e8302960"),
    (17, "mixed", "48:b58f7ee12326cd04"),
    (17, "prunes_files", "0:cbf29ce484222325"),
    (17, "prunes_manifests", "0:cbf29ce484222325"),
    (18, "all", "270:05f309bc195aedf7"),
    (18, "partition", "55:ae7246808022202f"),
    (18, "bounds", "90:cd2526ffaedefd39"),
    (18, "mixed", "81:e4cc6bda7a35ded2"),
    (18, "prunes_files", "0:cbf29ce484222325"),
    (18, "prunes_manifests", "0:cbf29ce484222325"),
    (19, "all", "0:cbf29ce484222325"),
    (19, "partition", "0:cbf29ce484222325"),
    (19, "bounds", "0:cbf29ce484222325"),
    (19, "mixed", "0:cbf29ce484222325"),
    (19, "prunes_files", "0:cbf29ce484222325"),
    (19, "prunes_manifests", "0:cbf29ce484222325"),
    (20, "all", "8:057ec77726550840"),
    (20, "partition", "2:72fd92984ca8c49e"),
    (20, "bounds", "4:192b4391e6755eb7"),
    (20, "mixed", "2:c8885672f6788cbd"),
    (20, "prunes_files", "0:cbf29ce484222325"),
    (20, "prunes_manifests", "0:cbf29ce484222325"),
    (21, "all", "148:5947c4c9b8e2cc19"),
    (21, "partition", "70:8d14181cbb35201b"),
    (21, "bounds", "51:fe90ef3a886437c6"),
    (21, "mixed", "0:cbf29ce484222325"),
    (21, "prunes_files", "0:cbf29ce484222325"),
    (21, "prunes_manifests", "0:cbf29ce484222325"),
    (22, "all", "177:68ea7044b0c2d185"),
    (22, "partition", "31:55dd3906b3008eb9"),
    (22, "bounds", "53:bff9cbb53a34a78d"),
    (22, "mixed", "65:cdc8fdf762b515e5"),
    (22, "prunes_files", "0:cbf29ce484222325"),
    (22, "prunes_manifests", "0:cbf29ce484222325"),
    (23, "all", "100:6173f31ba2231006"),
    (23, "partition", "18:8cf9a4ddeb190a84"),
    (23, "bounds", "25:47daab5d71cbe4dc"),
    (23, "mixed", "35:ab5e67ab3e1ddfcc"),
    (23, "prunes_files", "0:cbf29ce484222325"),
    (23, "prunes_manifests", "0:cbf29ce484222325"),
    (24, "all", "294:3d4473c7dc1b3870"),
    (24, "partition", "67:0005d445457804ed"),
    (24, "bounds", "87:d134d535695c26b1"),
    (24, "mixed", "103:b099ecf6ea36cd14"),
    (24, "prunes_files", "0:cbf29ce484222325"),
    (24, "prunes_manifests", "0:cbf29ce484222325"),
    (25, "all", "0:cbf29ce484222325"),
    (25, "partition", "0:cbf29ce484222325"),
    (25, "bounds", "0:cbf29ce484222325"),
    (25, "mixed", "0:cbf29ce484222325"),
    (25, "prunes_files", "0:cbf29ce484222325"),
    (25, "prunes_manifests", "0:cbf29ce484222325"),
    (26, "all", "10:c2318847055efdd5"),
    (26, "partition", "2:87954540d0617ba8"),
    (26, "bounds", "2:0dbc8ac3283e2496"),
    (26, "mixed", "2:44766c36a43a12fb"),
    (26, "prunes_files", "0:cbf29ce484222325"),
    (26, "prunes_manifests", "0:cbf29ce484222325"),
    (27, "all", "115:609c84343ec672fd"),
    (27, "partition", "59:991e309e3c4b5310"),
    (27, "bounds", "37:af0b8ebe6db4f63e"),
    (27, "mixed", "0:cbf29ce484222325"),
    (27, "prunes_files", "0:cbf29ce484222325"),
    (27, "prunes_manifests", "0:cbf29ce484222325"),
    (28, "all", "91:df358d328f4926c6"),
    (28, "partition", "15:3ae644b713b5f557"),
    (28, "bounds", "29:c9b92a006ab2bbac"),
    (28, "mixed", "30:d8af0bb7bd10ccb3"),
    (28, "prunes_files", "0:cbf29ce484222325"),
    (28, "prunes_manifests", "0:cbf29ce484222325"),
    (29, "all", "204:852985fb58e0c461"),
    (29, "partition", "25:62ffdcfb49411c54"),
    (29, "bounds", "53:0fed65d3dba8b4bd"),
    (29, "mixed", "85:73d584a606575abf"),
    (29, "prunes_files", "0:cbf29ce484222325"),
    (29, "prunes_manifests", "0:cbf29ce484222325"),
];

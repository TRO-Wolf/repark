use super::{cube, rollup};

fn single(count: usize) -> Vec<Vec<usize>> {
    (0..count).map(|at| vec![at]).collect()
}

#[test]
fn a_rollup_expands_from_every_key_down_to_the_empty_set_as_spark_does() {
    assert_eq!(
        rollup(&single(3)),
        vec![vec![0, 1, 2], vec![0, 1], vec![0], Vec::new()]
    );
    assert_eq!(rollup(&[vec![0, 1]]), vec![vec![0, 1], Vec::new()]);
}

#[test]
fn a_cube_expands_in_the_order_of_sparks_grouping_id() {
    assert_eq!(
        cube(&single(3)),
        vec![
            vec![0, 1, 2],
            vec![0, 1],
            vec![0, 2],
            vec![0],
            vec![1, 2],
            vec![1],
            vec![2],
            Vec::new(),
        ]
    );
    assert_eq!(
        cube(&[vec![0, 1], vec![2]]),
        vec![vec![0, 1, 2], vec![0, 1], vec![2], Vec::new()]
    );
}

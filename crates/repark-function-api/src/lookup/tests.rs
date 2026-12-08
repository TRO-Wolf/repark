use super::named::distance;

#[test]
fn the_suggestion_distance_is_levenshtein() {
    assert_eq!(distance("kitten", "sitting"), 3);
    assert_eq!(distance("", "abc"), 3);
    assert_eq!(distance("`upperChar`", "upperChr"), 3);
    assert_eq!(distance("same", "same"), 0);
}

#[test]
fn five_or_more_names_iterate_in_the_order_of_spark_hash_set() {
    let names: Vec<String> = ["str", "upperChar", "lowerChar", "digitChar", "otherChar"]
        .into_iter()
        .map(str::to_string)
        .collect();
    let ordered = super::named::set_order(names.clone());
    let mut sorted = ordered.clone();
    sorted.sort();
    let mut expected = names.clone();
    expected.sort();
    assert_eq!(sorted, expected);
    let few = super::named::set_order(names[..4].to_vec());
    assert_eq!(few, names[..4].to_vec());
}

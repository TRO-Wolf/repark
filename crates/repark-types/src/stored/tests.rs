mod generate;
mod hostile;
mod totality;

use std::time::Instant;

use repark_error::text::{Text, print_value, read_value};

use crate::collate::Collation;
use crate::columns::{Field, Metadata, MetadataValue, Schema};
use crate::failure::MAX_NESTING;
use crate::literal::{ArrayValue, Scalar};
use crate::logical::DataType;
use generate::Gen;

const EACH: usize = 20_000;
const MUTATIONS: usize = 6;
const SMALL_STACK: usize = 2 << 20;

fn on_small_stack(work: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(work)
        .expect("spawn")
        .join()
        .expect("the work finished on a 2 MiB stack");
}

fn read_back<T: Text>(text: &str) -> T {
    read_value(text).unwrap_or_else(|error| panic!("{}\n{text}", error.message()))
}

#[test]
fn stored_types_round_trip() {
    let mut generator = Gen::new(5);
    for _ in 0..EACH {
        let data_type = generator.data_type(0);
        let first = print_value(&data_type).expect("a stored text");
        assert_eq!(
            first,
            print_value(&data_type).expect("a stored text"),
            "a second print differs"
        );
        let back: DataType = read_back(&first);
        assert!(back.equals_exact(&data_type), "read back unequal:\n{first}");
        assert_eq!(print_value(&back).expect("a stored text"), first);
    }
    assert_eq!(generator.types.len(), 26, "{:?}", generator.types);
    assert_eq!(generator.ranges.len(), 13, "{:?}", generator.ranges);
}

#[test]
fn stored_values_round_trip() {
    let mut generator = Gen::new(9);
    for _ in 0..EACH {
        let value = generator.scalar(0);
        let first = print_value(&value).expect("a stored text");
        assert_eq!(
            first,
            print_value(&value).expect("a stored text"),
            "a second print differs"
        );
        let back: Scalar = read_back(&first);
        assert!(back.is_identical(&value), "read back unequal:\n{first}");
        assert!(back.data_type().equals_exact(&value.data_type()), "{first}");
        assert_eq!(print_value(&back).expect("a stored text"), first);
    }
    assert_eq!(generator.values.len(), 22, "{:?}", generator.values);
    assert_eq!(generator.ranges.len(), 13, "{:?}", generator.ranges);
}

#[test]
fn fields_schemas_metadata_and_collations_round_trip() {
    let mut generator = Gen::new(31);
    for _ in 0..2_000 {
        let inner = generator.data_type(1);
        let field = generator.field(inner);
        let back: Field = read_back(&print_value(&field).expect("a stored text"));
        assert!(back.equals_exact(&field));
        let schema = Schema::new(vec![field.clone(), generator.field(DataType::Date)]);
        assert!(
            read_back::<Schema>(&print_value(&schema).expect("a stored text"))
                .equals_exact(&schema)
        );
        let metadata = generator.metadata(0);
        assert_eq!(
            read_back::<Metadata>(&print_value(&metadata).expect("a stored text")),
            metadata
        );
        let value = MetadataValue::Metadata(metadata);
        assert_eq!(
            read_back::<MetadataValue>(&print_value(&value).expect("a stored text")),
            value
        );
    }
    let collation = Collation::from_name("UNICODE_CI").expect("collation");
    assert_eq!(
        print_value(&collation).expect("a stored text"),
        "\"UNICODE_CI\"\n"
    );
    assert_eq!(read_back::<Collation>("\"UNICODE_CI\""), collation);
    assert!(read_value::<Collation>("\"NO_SUCH\"").is_err());
}

#[test]
fn known_forms_print_as_before() {
    let field = Field::new("a b", DataType::Integer, true)
        .with_comment("c")
        .with_id(crate::columns::FieldId::new(3));
    let data_type = DataType::Struct(vec![field, Field::new("d", DataType::Date, false)]);
    let text = "(struct (field \"a b\" int true :metadata [(entry \"comment\" \"c\")] :id 3) (field \"d\" date false))\n";
    assert_eq!(print_value(&data_type).expect("a stored text"), text);
    let value = Scalar::Array(
        ArrayValue::new(
            DataType::Long,
            true,
            vec![Scalar::Long(1), Scalar::Null(DataType::Long)],
        )
        .expect("array"),
    );
    assert_eq!(
        print_value(&value).expect("a stored text"),
        "(array (array long true) [(long 1) (null long)])\n"
    );
    let metadata = Metadata::new().with(
        "k",
        MetadataValue::Array(vec![MetadataValue::Double(-0.0), MetadataValue::Null]),
    );
    assert_eq!(
        print_value(&metadata).expect("a stored text"),
        "[(entry \"k\" (array [(double -0.0) null]))]\n"
    );
    assert!(read_value::<Scalar>("(char 5 \"ab\")").is_err());
    assert!(read_value::<Scalar>("(char 99999999 \"ab\")").is_err());
    assert!(read_value::<Scalar>("(char 5 \"ab   \")").is_ok());
}

fn mutated<T: Text>(text: &str, g: &mut Gen, same: impl Fn(&T, &T) -> bool) -> (usize, usize) {
    let mut counts = (0, 0);
    for _ in 0..MUTATIONS {
        let changed = hostile::mutate(text, g);
        match read_value::<T>(&changed) {
            Ok(value) => {
                let again: T = read_back(&print_value(&value).expect("a stored text"));
                assert!(same(&again, &value), "{changed}");
                counts.0 += 1;
            }
            Err(_) => counts.1 += 1,
        }
    }
    counts
}

#[test]
fn hostile_type_and_value_texts_never_panic() {
    let started = Instant::now();
    let mut generator = Gen::new(41);
    let mut totals = [0usize; 4];
    for _ in 0..EACH {
        let text = print_value(&generator.data_type(0)).expect("a stored text");
        let (read, refused) = mutated::<DataType>(&text, &mut generator, DataType::equals_exact);
        totals[0] += read;
        totals[1] += refused;
        let text = print_value(&generator.scalar(0)).expect("a stored text");
        let (read, refused) = mutated::<Scalar>(&text, &mut generator, Scalar::is_identical);
        totals[2] += read;
        totals[3] += refused;
    }
    assert_eq!(totals.iter().sum::<usize>(), 2 * EACH * MUTATIONS);
    println!(
        "hostile types read={} refused={} values read={} refused={} in {:?}",
        totals[0],
        totals[1],
        totals[2],
        totals[3],
        started.elapsed()
    );
}

fn chain(levels: usize, kind: usize) -> DataType {
    let mut data_type = DataType::Integer;
    for _ in 0..levels {
        data_type = match kind {
            0 => DataType::array(data_type, true),
            1 => DataType::map(DataType::Integer, data_type, false),
            _ => DataType::Struct(vec![Field::new("a", data_type, true)]),
        };
    }
    data_type
}

#[test]
fn a_type_at_the_bound_reads_back_on_a_small_stack() {
    on_small_stack(|| {
        for kind in 0..3 {
            let at = chain(MAX_NESTING, kind);
            let back: DataType = read_back(&print_value(&at).expect("a stored text"));
            assert!(back.equals_exact(&at));
            assert_eq!(back.nesting(), MAX_NESTING);
            drop(back);
            let past = print_value(&chain(MAX_NESTING + 1, kind)).expect("a stored text");
            assert!(read_value::<DataType>(&past).is_err());
        }
    });
}

#[test]
fn a_value_at_the_bound_reads_back_on_a_small_stack() {
    on_small_stack(|| {
        let element = chain(MAX_NESTING - 1, 0);
        let nulls = vec![Scalar::Null(element.clone())];
        let value = Scalar::Array(ArrayValue::new(element, true, nulls).expect("at the bound"));
        let back: Scalar = read_back(&print_value(&value).expect("a stored text"));
        assert!(back.is_identical(&value));
        drop(back);
        let past = print_value(&chain(MAX_NESTING, 0)).expect("a stored text");
        let text = format!("(array (array {} true) [])", past.trim_end());
        assert!(read_value::<Scalar>(&text).is_err());
    });
}

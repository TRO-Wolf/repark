use super::on_small_stack;
use crate::stack::PLAN_NESTING_LIMIT;
use crate::text::{Reader, Text, Writer, print_value, read_value};
use crate::{Error, deep_enum, deep_struct};

pub struct Leaf { pub value: i64 }
deep_struct!(Leaf { value });
pub enum Node { Leaf(Leaf), Not(Box<Node>) }
deep_enum!(Node { Leaf(leaf), Not(inner) });
impl Text for Node {
    const MAX_DEPTH: usize = PLAN_NESTING_LIMIT;
    fn write(&self, w: &mut Writer) {
        if w.is_cut() { return; }
        match self { Node::Leaf(leaf) => leaf.value.write(w), Node::Not(inner) => { w.open("Not"); inner.write(w); w.close(); } }
    }
    fn read(r: &mut Reader) -> Result<Self, Error> {
        if r.peek_tag().is_none() { return Ok(Node::Leaf(Leaf { value: i64::read(r)? })); }
        r.open("Not")?; let inner = Node::read(r)?; r.close()?; Ok(Node::Not(Box::new(inner)))
    }
}

fn chain(levels: usize, value: i64) -> Node {
    let mut node = Node::Leaf(Leaf { value });
    for _ in 0..levels {
        node = Node::Not(Box::new(node));
    }
    node
}

fn unchain(mut node: Node) {
    while let Node::Not(inner) = node {
        node = *inner;
    }
}

#[test]
fn a_node_type_from_the_exported_macros_is_safe_at_the_limit() {
    on_small_stack(|| {
        let tree = chain(PLAN_NESTING_LIMIT, 1);
        let text = print_value(&tree).expect("a stored text");
        let back: Node = read_value(&text).expect("a tree at the limit reads back");
        assert!(back == tree, "read back unequal");
        let copy = tree.clone();
        assert!(copy == tree, "a clone compares unequal");
        assert!(
            chain(PLAN_NESTING_LIMIT, 2) != tree,
            "a changed leaf compares equal"
        );
        let shown = format!("{tree:?}");
        assert!(shown.starts_with("Not(Not(") && shown.contains("Leaf(Leaf { value: 1 })"));
        let past = print_value(&chain(PLAN_NESTING_LIMIT + 1, 1)).expect("a stored text");
        assert!(
            read_value::<Node>(&past).is_err(),
            "a tree past the limit was read"
        );
        let deep = chain(4 * PLAN_NESTING_LIMIT, 1);
        let copy = deep.clone();
        assert!(copy == deep, "a deep clone compares unequal");
        unchain(copy);
        unchain(deep);
    });
}

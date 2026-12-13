use repark_error::Error;
use repark_plan_logical::Expr as Bound;
use repark_plan_spec::{CallScope, Expr, ExprKind, Name, Origin};
use repark_types::Scalar;

use crate::analyze::Binder;
use crate::expr::Typed;
use crate::output::Shape;
use crate::rules::FieldName;
use crate::scope::ScopeStack;
use crate::unsupported::Unsupported;

const SLOT: char = '\u{1}';
const ZIP: &str = "arrays_zip";

pub(crate) fn constructor(name: &Name, scope: &CallScope) -> Option<bool> {
    let Some([single]) = name.parts() else {
        return None;
    };
    if single != "struct" {
        return None;
    }
    match scope {
        CallScope::Builtin => Some(false),
        CallScope::Internal => Some(true),
        CallScope::Any => None,
    }
}

fn slot(at: usize) -> String {
    format!("{SLOT}{at}{SLOT}")
}

fn plain(alias: &str) -> bool {
    let mut characters = alias.chars();
    characters
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && characters.all(|next| next.is_ascii_alphanumeric() || next == '_')
}

impl Binder<'_> {
    pub(crate) fn is_zip(&self, name: &str) -> bool {
        self.inputs.dialect.identifiers().same(name, ZIP, false)
    }

    pub(crate) fn structure(
        &mut self,
        origin: &Origin,
        args: &[Expr],
        row: bool,
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        let declaration = self.declared(origin, "named_struct", args.len() * 2)?;
        let mut given = Vec::with_capacity(args.len() * 2);
        let mut values = Vec::with_capacity(args.len());
        let mut pairs = Vec::with_capacity(args.len());
        let mut aliased = false;
        for (place, arg) in args.iter().enumerate() {
            if let ExprKind::Star { .. } = &arg.kind {
                let star = Unsupported::Constructor("a star argument of struct");
                return Err(self.refuse(&star, &arg.origin));
            }
            let name = self.inputs.dialect.output().field(arg, place, false);
            let mut shown = slot(place * 2 + 1);
            let value = if let ExprKind::Alias { value, names, .. } = &arg.kind {
                let ([alias], true) = (names.as_slice(), plain(name.text())) else {
                    let quoted = Unsupported::Constructor("a struct field alias that needs quotes");
                    return Err(self.refuse(&quoted, &arg.origin));
                };
                shown = format!("{shown} AS {alias}");
                aliased = true;
                value.as_ref()
            } else {
                arg
            };
            pairs.push(format!("{}, {shown}", slot(place * 2)));
            values.push(shown);
            let literal = Scalar::string(name.text());
            given.push(Typed {
                expr: Bound::Literal(literal.clone()),
                shape: Shape::Literal(literal),
            });
            given.push(self.expr(value, stack)?);
        }
        let mut typed = self.call_typed(origin, declaration, given, None)?;
        let spelled = if !row {
            Some(format!("struct({})", values.join(", ")))
        } else if aliased {
            Some(format!("named_struct({})", pairs.join(", ")))
        } else {
            None
        };
        if let (Shape::Call { spelled: held, .. }, Some(spelled)) = (&mut typed.shape, spelled) {
            *held = Some(spelled);
        }
        Ok(typed)
    }

    pub(crate) fn zipped(
        &mut self,
        origin: &Origin,
        args: &[Expr],
        stack: &ScopeStack,
    ) -> Result<Typed, Error> {
        let arguments: Vec<&Expr> = args.iter().collect();
        let typed = self.call(origin, ZIP, &arguments, stack)?;
        let output = self.inputs.dialect.output();
        let named = args
            .iter()
            .enumerate()
            .any(|(place, arg)| matches!(output.field(arg, place, true), FieldName::Written(_)));
        if named {
            let what = Unsupported::Constructor("an arrays_zip argument that names its field");
            return Err(self.refuse(&what, origin));
        }
        Ok(typed)
    }
}

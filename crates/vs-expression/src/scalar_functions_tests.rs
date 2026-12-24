use super::*;

// An undeclared result has no type, so the typed pass would not read its empty string as NULL.
// CASE is typed by its own node kind.
#[test]
fn every_function_declares_its_result_rule() {
    let undeclared: Vec<&str> = SCALAR_FUNCTIONS
        .iter()
        .filter(|function| match function.typing {
            Typing::Single(result, _) => result == ResultRule::Other,
            Typing::Overloads(overloads) => overloads
                .iter()
                .any(|overload| overload.result == ResultRule::Other),
        })
        .map(|function| function.name)
        .collect();
    assert_eq!(undeclared, ["CASE"]);
}

/// Whether `earlier` matches every type `later` matches.
fn takes_all_of(earlier: ArgType, later: ArgType) -> bool {
    let integer = |ty: ExasolType| matches!(ty, ExasolType::Decimal(d) if d.scale() == 0);
    match (earlier, later) {
        (a, b) if a == b => true,
        (ArgType::Kind(Kind::Number), ArgType::Exact(ty)) => {
            matches!(ty, ExasolType::Decimal(_) | ExasolType::DoublePrecision)
        }
        (ArgType::Kind(Kind::Number), ArgType::Kind(Kind::Integer) | ArgType::IntegerUpTo(_)) => {
            true
        }
        (ArgType::Kind(Kind::Integer), ArgType::Exact(ty)) => integer(ty),
        (ArgType::Kind(Kind::Integer), ArgType::IntegerUpTo(_)) => true,
        (ArgType::IntegerUpTo(digits), ArgType::Exact(ExasolType::Decimal(d))) => {
            d.scale() == 0 && d.precision() <= digits
        }
        (ArgType::IntegerUpTo(a), ArgType::IntegerUpTo(b)) => b <= a,
        (ArgType::Kind(Kind::Text), ArgType::Exact(ty)) => ty.is_character(),
        (ArgType::Kind(Kind::Timestamp), ArgType::Exact(ty)) => {
            matches!(ty, ExasolType::Timestamp { .. })
        }
        _ => false,
    }
}

// The first match wins, so an overload behind one that takes all its types never applies, such as
// an integer overload behind a number one.
#[test]
fn no_overload_is_hidden_by_an_earlier_one() {
    let mut hidden = Vec::new();
    for function in SCALAR_FUNCTIONS {
        let Typing::Overloads(overloads) = function.typing else {
            continue;
        };
        for (i, later) in overloads.iter().enumerate() {
            let shadowed = overloads[..i].iter().any(|earlier| {
                earlier.args.len() == later.args.len()
                    && earlier
                        .args
                        .iter()
                        .zip(later.args)
                        .all(|(a, b)| takes_all_of(*a, *b))
            });
            if shadowed {
                hidden.push((function.name, later.args));
            }
        }
    }
    assert!(hidden.is_empty(), "hidden overloads: {hidden:?}");
}

#[test]
fn hidden_overload_check_sees_an_integer_behind_a_number() {
    assert!(takes_all_of(
        ArgType::Kind(Kind::Number),
        ArgType::Kind(Kind::Integer)
    ));
    assert!(!takes_all_of(
        ArgType::Kind(Kind::Integer),
        ArgType::Kind(Kind::Number)
    ));
    assert!(!takes_all_of(
        ArgType::IntegerUpTo(15),
        ArgType::Exact(ExasolType::decimal(16, 0))
    ));
}

#[test]
fn integer_digits_follow_exasol() {
    assert_eq!(IntegerDigits::OneMoreThanWidest.of(&[10, 5]), Some(11));
    assert_eq!(IntegerDigits::Sum.of(&[10, 5]), Some(15));
    assert_eq!(IntegerDigits::Narrowest.of(&[10, 5]), Some(5));
    assert_eq!(IntegerDigits::Widest.of(&[3]), Some(3));
}

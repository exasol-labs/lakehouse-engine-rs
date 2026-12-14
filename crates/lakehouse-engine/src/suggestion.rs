//! The did-you-mean hint of an unknown name, shared by the property and CONNECTION field checks.

const SUGGESTION_MAX_EDITS: usize = 2;

/// ` (did you mean '<nearest>'?)` when [`nearest_name`] finds a candidate, else empty.
pub(crate) fn suggestion(name: &str, candidates: &[&str]) -> String {
    nearest_name(name, candidates)
        .map(|nearest| format!(" (did you mean '{nearest}'?)"))
        .unwrap_or_default()
}

/// The candidate at most [`SUGGESTION_MAX_EDITS`] edits from `unknown`, ignoring case; a tie
/// goes to the alphabetically first.
fn nearest_name<'a>(unknown: &str, candidates: &[&'a str]) -> Option<&'a str> {
    let folded: Vec<char> = unknown.to_uppercase().chars().collect();
    candidates
        .iter()
        .map(|&candidate| {
            let candidate_chars: Vec<char> = candidate.to_uppercase().chars().collect();
            (edit_distance(&folded, &candidate_chars), candidate)
        })
        .filter(|&(distance, _)| distance <= SUGGESTION_MAX_EDITS)
        .min()
        .map(|(_, candidate)| candidate)
}

fn edit_distance(a: &[char], b: &[char]) -> usize {
    let mut previous: Vec<usize> = (0..=b.len()).collect();
    for (i, &a_char) in a.iter().enumerate() {
        let mut current = vec![i + 1];
        for (j, &b_char) in b.iter().enumerate() {
            let substitution = previous[j] + usize::from(a_char != b_char);
            current.push(substitution.min(previous[j + 1] + 1).min(current[j] + 1));
        }
        previous = current;
    }
    previous[b.len()]
}

#[cfg(test)]
#[path = "suggestion_tests.rs"]
mod tests;

use super::*;

fn days(text: &str) -> i32 {
    NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .expect("a valid date")
        .num_days_from_ce()
        - EPOCH_FROM_CE
}

/// Scenario: DATE_TRUNC truncates on calendar fields across Exasol's whole date range
#[test]
fn first_day_truncates_across_exasols_whole_date_range() {
    let cases = [
        ("0001-01-01", "year", "0001-01-01"),
        ("0001-12-31", "quarter", "0001-10-01"),
        ("1600-02-29", "month", "1600-02-01"),
        ("1969-12-31", "quarter", "1969-10-01"),
        ("1970-01-01", "month", "1970-01-01"),
        ("2024-06-15", "quarter", "2024-04-01"),
        ("9999-12-31", "year", "9999-01-01"),
        ("9999-12-31", "month", "9999-12-01"),
    ];
    for (date, unit, expected) in cases {
        assert_eq!(
            first_day(days(date), unit),
            Some(days(expected)),
            "{unit} of {date}"
        );
    }
    assert_eq!(first_day(days("2024-06-15"), "week"), None);
}

/// Scenario: DATE_TRUNC truncates on calendar fields across Exasol's whole date range
#[test]
fn first_instant_floors_a_nanosecond_before_1970() {
    let micros = |date: &str| i64::from(days(date)) * MICROS_PER_DAY;
    let last_nanosecond_of_november = micros("1969-12-01") * 1_000 - 1;
    assert_eq!(
        first_instant(last_nanosecond_of_november, NANOS_PER_DAY, "month"),
        Some(micros("1969-11-01"))
    );
    assert_eq!(
        first_instant(micros("2024-06-15") + 1, MICROS_PER_DAY, "year"),
        Some(micros("2024-01-01"))
    );
}

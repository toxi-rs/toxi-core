//! Captured segments, and what they deserialize into.

use super::*;
use std::sync::Arc;
use serde::Deserialize;

fn params(pairs: &[(&str, &str)]) -> Params {
    let mut p = Params::with_capacity(pairs.len());
    for (k, v) in pairs {
        p.push(Arc::from(*k), *v);
    }
    p
}

#[test]
fn a_numeric_segment_stays_a_string() {
    let p = params(&[("version", "3.2")]);
    assert_eq!(p.get("version").and_then(|v| v.as_str()), Some("3.2"));
    assert_eq!(p.get("version").unwrap().to_string(), "3.2");
}

#[test]
fn missing_names_are_none() {
    let p = params(&[("id", "7")]);
    assert!(p.get("slug").is_none());
}

#[test]
fn deserializes_into_a_struct() {
    #[derive(Deserialize, PartialEq, Debug)]
    struct Route {
        user_id: String,
        post_id: u32,
    }
    let p = params(&[("user_id", "abc"), ("post_id", "42")]);
    let got = Route::deserialize(&p).unwrap();
    assert_eq!(
        got,
        Route {
            user_id: "abc".into(),
            post_id: 42
        }
    );
}

#[test]
fn deserializes_into_a_tuple_in_declaration_order() {
    let p = params(&[("a", "1"), ("b", "two")]);
    let got = <(u8, String)>::deserialize(&p).unwrap();
    assert_eq!(got, (1, "two".to_string()));
}

#[test]
fn a_tuple_of_the_wrong_width_is_an_error() {
    let p = params(&[("a", "1")]);
    let err = <(u8, u8)>::deserialize(&p).unwrap_err();
    assert!(err.message().contains("asked for 2"), "{err}");
}

#[test]
fn a_string_segment_is_not_parsed_as_a_number() {
    #[derive(Deserialize)]
    struct Route {
        version: String,
    }
    let p = params(&[("version", "3.2")]);
    assert_eq!(Route::deserialize(&p).unwrap().version, "3.2");
}

#[test]
fn a_bad_number_names_the_parameter() {
    #[derive(Deserialize, Debug)]
    struct Route {
        #[allow(dead_code)]
        id: u32,
    }
    let p = params(&[("id", "not-a-number")]);
    let err = Route::deserialize(&p).unwrap_err();
    assert!(err.message().contains("`id`"), "{err}");
    assert!(err.message().contains("not-a-number"), "{err}");
}

#[test]
fn optional_parameters_deserialize() {
    #[derive(Deserialize)]
    struct Route {
        id: Option<u32>,
    }
    let p = params(&[("id", "9")]);
    assert_eq!(Route::deserialize(&p).unwrap().id, Some(9));
}

#[test]
fn booleans_accept_the_usual_spellings() {
    #[derive(Deserialize)]
    struct Route {
        flag: bool,
    }
    for (text, expected) in [("true", true), ("1", true), ("false", false), ("off", false)] {
        let p = params(&[("flag", text)]);
        assert_eq!(Route::deserialize(&p).unwrap().flag, expected, "{text}");
    }
}

#[test]
fn the_last_duplicate_name_wins() {
    let p = params(&[("id", "first"), ("id", "second")]);
    assert_eq!(p.get("id").unwrap().get(), "second");
}

#[test]
fn a_single_parameter_deserializes_into_a_scalar() {
    let p = params(&[("id", "42")]);
    assert_eq!(i64::deserialize(&p).unwrap(), 42);
    assert_eq!(u32::deserialize(&p).unwrap(), 42);

    let p = params(&[("slug", "hello")]);
    assert_eq!(String::deserialize(&p).unwrap(), "hello");
}

#[test]
fn a_scalar_against_several_parameters_says_so() {
    let p = params(&[("a", "1"), ("b", "2")]);
    let err = i64::deserialize(&p).unwrap_err().to_string();
    assert!(err.contains("single path parameter"), "{err}");
}

#[test]
fn a_scalar_that_does_not_parse_names_the_parameter() {
    let p = params(&[("id", "abc")]);
    let err = i64::deserialize(&p).unwrap_err().to_string();
    assert!(err.contains("id"), "{err}");
}

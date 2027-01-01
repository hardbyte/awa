//! `#[derive(JobArgs)]` on structs with lifetimes, type parameters, const
//! parameters and where clauses. No database: these check that the derive
//! compiles and what it reports.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::model::JobOutput;
use awa::JobArgs;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, JobArgs)]
#[awa(kind = "send_email")]
struct SendEmailRef<'a> {
    to: &'a str,
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct Envelope<T> {
    body: T,
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct Keyed<K, V>
where
    K: Ord,
{
    key: K,
    value: V,
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct Padded<const N: usize> {
    fill: u8,
}

#[derive(Debug, Serialize, Deserialize)]
struct Receipt {
    sent: u32,
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
#[awa(output = Receipt)]
struct Deliver<'a, T: Clone> {
    to: &'a str,
    payload: T,
}

/// A bound that serde is told about, but which the field types don't imply.
#[derive(Debug, Serialize, JobArgs)]
#[serde(bound(serialize = "T: ToString"))]
struct Labelled<T> {
    #[serde(serialize_with = "as_text")]
    label: T,
}

fn as_text<T: ToString, S: serde::Serializer>(value: &T, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&value.to_string())
}

fn output_of<J: JobOutput>(_: &J) -> &'static str {
    std::any::type_name::<J::Output>()
}

#[test]
fn a_borrowing_struct_is_a_job() {
    let to = String::from("a@example.com");
    let job = SendEmailRef { to: &to };
    assert_eq!(job.kind_str(), "send_email");
    assert_eq!(
        serde_json::to_value(&job).unwrap(),
        serde_json::json!({"to": "a@example.com"})
    );
}

#[test]
fn one_kind_covers_every_type_argument() {
    assert_eq!(Envelope::<u32>::kind(), "envelope");
    assert_eq!(Envelope::<String>::kind(), "envelope");
    assert_eq!(Keyed::<String, Vec<u8>>::kind(), "keyed");
    assert_eq!(Padded::<4>::kind(), "padded");
    assert_eq!(Labelled { label: 7_u8 }.kind_str(), "labelled");
}

#[test]
fn a_declared_output_carries_the_generics_too() {
    let job = Deliver {
        to: "a@example.com",
        payload: 3_u8,
    };
    assert_eq!(job.kind_str(), "deliver");
    assert_eq!(Deliver::<u8>::output_type(), Some("Receipt"));
    assert!(output_of(&job).ends_with("Receipt"));
}

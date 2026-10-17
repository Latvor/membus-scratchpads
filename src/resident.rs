//! Flush-only adapter to the exact shared Rust SDK candidate. No private KV wire.
use crate::{Backend, Error, Result};
use membus::client::{self, Ack, Client, Deadline, MutationRequest, Transport};
use std::time::{Duration, Instant};

pub struct Resident<T: Transport> {
    pub client: Client<T>,
    pub budget: Duration,
    reads: u64,
}
impl<T: Transport> Resident<T> {
    pub fn new(client: Client<T>, budget: Duration) -> Self {
        Self {
            client,
            budget,
            reads: 0,
        }
    }
    fn deadline(&self) -> Deadline {
        Deadline {
            unix_ms: membus::now_ms().saturating_add(self.budget.as_millis() as u64),
            local: Instant::now() + self.budget,
        }
    }
}
fn map(e: client::Error) -> Error {
    match e {
        client::Error::Refused(r) => match r.code {
            7 | 8 | 9 => Error::Capacity,
            12 => Error::Conflict,
            19 => Error::PendingConflict,
            14 => Error::OperationMismatch,
            _ => Error::Unavailable(format!("{}:{}", r.code, r.name)),
        },
        client::Error::Uncertain { .. } => Error::Uncertain(e.to_string()),
        _ => Error::Unavailable(e.to_string()),
    }
}
impl<T: Transport> Backend for Resident<T> {
    fn get(&mut self, key: &str) -> Result<Option<(u64, Vec<u8>)>> {
        self.reads = self.reads.checked_add(1).ok_or(Error::Capacity)?;
        let d = self.deadline();
        let v = self
            .client
            .get("scratch", key, &format!("scratch-read-{}", self.reads), d)
            .map_err(map)?;
        v.map(|v| {
            if v.ack != Ack::Flush {
                Err(Error::Incompatible)
            } else {
                Ok((v.version, v.bytes))
            }
        })
        .transpose()
    }
    fn cas(&mut self, key: &str, expected: u64, value: &[u8], op_id: &str) -> Result<u64> {
        let mut attempt = self
            .client
            .prepare(MutationRequest {
                operation_id: op_id.into(),
                namespace: "scratch".into(),
                key: key.into(),
                value: value.to_vec(),
                ack: Ack::Flush,
                expected: Some(expected),
            })
            .map_err(map)?;
        let d = self.deadline();
        // No retry. A caller reconnects and re-reads the fixed record/intent before another call.
        self.client
            .mutate(&mut attempt, d)
            .map(|r| r.version)
            .map_err(map)
    }
}

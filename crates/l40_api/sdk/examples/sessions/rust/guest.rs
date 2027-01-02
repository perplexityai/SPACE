#![cfg(target_arch = "wasm32")]

use serde_json::{Value, json};
use std::{cell::RefCell, collections::BTreeMap};

wit_bindgen::generate!({ path: "../worker.wit" });

#[derive(Default)]
struct Session {
    turn: u32,
    cart: BTreeMap<String, u64>,
}

impl Session {
    fn act(&mut self, request: Value) -> String {
        match request["tool"].as_str() {
            Some("add") => {
                let item = request["item"].as_str().unwrap_or("");
                let quantity = request["quantity"].as_u64().unwrap_or(0);
                if !matches!(item, "apple" | "pear") || !(1..=99).contains(&quantity) {
                    return "invalid".into();
                }
                *self.cart.entry(item.to_owned()).or_default() += quantity;
                "saved".into()
            }
            Some("quote") if self.cart.is_empty() => "empty".into(),
            Some("quote") => match get() {
                Err(code) => format!("denied:{code}"),
                Ok(data) => {
                    let prices: BTreeMap<String, u64> =
                        serde_json::from_slice(&data).expect("fixture catalog");
                    let total: u64 = self.cart.iter().map(|(key, n)| prices[key] * n).sum();
                    format!("cents:{total}")
                }
            },
            _ => "unknown".into(),
        }
    }
}

thread_local! { static STATE: RefCell<Session> = RefCell::default(); }
struct Worker;
impl Guest for Worker {
    fn invoke(input: Vec<u8>) -> Vec<u8> {
        STATE.with_borrow_mut(|session| {
            session.turn += 1;
            let result = session.act(serde_json::from_slice(&input).expect("fixture request"));
            serde_json::to_vec(&json!([session.turn, result, session.cart])).expect("JSON reply")
        })
    }
}
export!(Worker);

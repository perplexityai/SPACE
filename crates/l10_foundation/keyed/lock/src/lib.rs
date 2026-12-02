//! A map of per-key async mutexes: work on one key runs one caller at a
//! time, work on different keys runs concurrently, and a key's entry lives
//! only while some caller holds a gate for it.
//!
//! ```
//! use pplx_space_keyed_lock::KeyedLock;
//!
//! # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
//! let locks: KeyedLock<String> = KeyedLock::new();
//! let key = "a".to_string();
//!
//! let gate = locks.gate(&key);
//! let guard = gate.lock().await;
//! assert_eq!(locks.len(), 1);
//! drop(guard);
//! drop(gate);
//! assert!(locks.is_empty());
//! # });
//! ```

use std::hash::Hash;
use std::sync::Arc;

use dashmap::DashMap;

/// One `tokio` mutex per key, created on first use and retired when the
/// last [`KeyedLockGate`] for the key drops.
pub struct KeyedLock<K> {
    map: DashMap<K, Arc<tokio::sync::Mutex<()>>>,
}

impl<K: Eq + Hash + Clone> Default for KeyedLock<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Eq + Hash + Clone> KeyedLock<K> {
    pub fn new() -> Self {
        Self {
            map: DashMap::new(),
        }
    }

    /// Registers the caller on `key`'s mutex, creating the mutex if the key
    /// has no entry. Every gate for the same key shares one mutex until the
    /// last of them drops.
    pub fn gate<'a>(&'a self, key: &'a K) -> KeyedLockGate<'a, K> {
        KeyedLockGate {
            gate: Some(
                self.map
                    .entry(key.clone())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                    .clone(),
            ),
            map: &self.map,
            key,
        }
    }

    /// The number of keys with an entry.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

/// RAII retirement of one key's mutex. Runs on every drop, including a
/// future canceled while it waits at [`KeyedLockGate::lock`]: the gate
/// releases its reference and removes the entry once no gate holds it, so
/// entries for keys nobody holds cannot accumulate.
pub struct KeyedLockGate<'a, K: Eq + Hash> {
    map: &'a DashMap<K, Arc<tokio::sync::Mutex<()>>>,
    key: &'a K,
    /// `Some` from [`KeyedLock::gate`] until `drop` takes it.
    gate: Option<Arc<tokio::sync::Mutex<()>>>,
}

impl<K: Eq + Hash> KeyedLockGate<'_, K> {
    /// Waits for the key's mutex. The guard borrows the gate, so it always
    /// releases before the gate retires the entry.
    pub async fn lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        // Only `drop` takes the reference, and `lock` borrows the gate, so
        // it cannot run during or after `drop`.
        self.gate
            .as_ref()
            .expect("a gate holds its mutex until it drops")
            .lock()
            .await
    }
}

impl<K: Eq + Hash> Drop for KeyedLockGate<'_, K> {
    fn drop(&mut self) {
        // Release this gate's reference before deciding, so the last of
        // several gates dropping at once sees only the map's. A gate clones
        // the mutex only under the shard lock `remove_if` holds, so a count
        // of 1 there means no gate holds the entry and none can take it
        // before it goes.
        self.gate.take();
        self.map
            .remove_if(self.key, |_, gate| Arc::strong_count(gate) == 1);
    }
}

#[cfg(test)]
mod tests;

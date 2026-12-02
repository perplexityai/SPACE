//! A map of per-key async mutexes: work on one key runs one caller at a
//! time, work on different keys runs concurrently, and a key's entry lives
//! only while some caller holds a gate for it.
//!
//! [`KeyedLock::gate`] borrows the map and the key for one scope.
//! [`KeyedLock::owned_gate`] owns both, so its gate and guard can be stored
//! or moved to another task.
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

use std::fmt;
use std::hash::Hash;
use std::sync::Arc;

use dashmap::DashMap;

/// One `tokio` mutex per key, created on first use and retired when the
/// last gate for the key drops. A gate is a [`KeyedLockGate`] or an
/// [`OwnedKeyedLockGate`]; an [`OwnedKeyedLockGuard`] and an unfinished
/// [`OwnedKeyedLockGate::lock`] future each hold theirs.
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

    /// Like [`KeyedLock::gate`], but the gate owns a handle to the map and
    /// the key, so it and its guard can outlive the caller's borrow.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use pplx_space_keyed_lock::KeyedLock;
    ///
    /// let locks: Arc<KeyedLock<String>> = Arc::default();
    /// let guard = locks.owned_gate("a".to_string()).try_lock().unwrap();
    /// assert!(locks.owned_gate("a".to_string()).try_lock().is_err());
    /// drop(guard);
    /// assert!(locks.is_empty());
    /// ```
    pub fn owned_gate(self: &Arc<Self>, key: K) -> OwnedKeyedLockGate<K> {
        OwnedKeyedLockGate {
            gate: Some(
                self.map
                    .entry(key.clone())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                    .clone(),
            ),
            locks: Arc::clone(self),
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
        retire(self.map, self.key, &mut self.gate);
    }
}

/// The owned form of [`KeyedLockGate`], from [`KeyedLock::owned_gate`]. It
/// retires the key's mutex on drop the same way, including a future
/// canceled while it waits at [`OwnedKeyedLockGate::lock`].
pub struct OwnedKeyedLockGate<K: Eq + Hash> {
    locks: Arc<KeyedLock<K>>,
    key: K,
    /// `Some` from [`KeyedLock::owned_gate`] until `drop` takes it.
    gate: Option<Arc<tokio::sync::Mutex<()>>>,
}

impl<K: Eq + Hash> OwnedKeyedLockGate<K> {
    /// Waits for the key's mutex. The guard keeps the gate, so the key's
    /// entry stays until the guard drops.
    pub async fn lock(self) -> OwnedKeyedLockGuard<K> {
        // Canceled at this await, the future drops the pending `lock_owned`
        // and its reference before `self`: an async fn drops its body's
        // values before its parameters, as a plain function does. So the
        // gate decides with only its own reference left to release.
        let guard = Arc::clone(self.mutex()).lock_owned().await;
        OwnedKeyedLockGuard {
            _guard: guard,
            _gate: self,
        }
    }

    /// Takes the key's mutex if it is free. The gate is consumed either way:
    /// on failure it retires the entry if nobody else holds it.
    pub fn try_lock(self) -> Result<OwnedKeyedLockGuard<K>, tokio::sync::TryLockError> {
        let guard = Arc::clone(self.mutex()).try_lock_owned()?;
        Ok(OwnedKeyedLockGuard {
            _guard: guard,
            _gate: self,
        })
    }

    fn mutex(&self) -> &Arc<tokio::sync::Mutex<()>> {
        // Only `drop` takes the reference, and `lock` and `try_lock` own the
        // gate, so they cannot run during or after `drop`.
        self.gate
            .as_ref()
            .expect("a gate holds its mutex until it drops")
    }
}

impl<K: Eq + Hash> Drop for OwnedKeyedLockGate<K> {
    fn drop(&mut self) {
        retire(&self.locks.map, &self.key, &mut self.gate);
    }
}

/// Holds one key's mutex, from [`OwnedKeyedLockGate::lock`] or
/// [`OwnedKeyedLockGate::try_lock`]. When it drops it releases the mutex,
/// then retires the entry if no other gate holds the key.
#[must_use = "if unused the key's mutex is released immediately"]
pub struct OwnedKeyedLockGuard<K: Eq + Hash> {
    // Fields drop in declaration order: the mutex guard, with its reference
    // to the mutex, releases before the gate decides whether to retire it.
    _guard: tokio::sync::OwnedMutexGuard<()>,
    _gate: OwnedKeyedLockGate<K>,
}

// Prints the type name only: the keys are the caller's to print, and the
// map can be large.
impl<K> fmt::Debug for KeyedLock<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyedLock").finish_non_exhaustive()
    }
}

// Prints the type name only: the key is the caller's to print, and the
// map behind the gate can be large.
impl<K: Eq + Hash> fmt::Debug for KeyedLockGate<'_, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyedLockGate").finish_non_exhaustive()
    }
}

// Prints the type name only: the key is the caller's to print, and the
// map behind the gate can be large.
impl<K: Eq + Hash> fmt::Debug for OwnedKeyedLockGate<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedKeyedLockGate").finish_non_exhaustive()
    }
}

impl<K: Eq + Hash> fmt::Debug for OwnedKeyedLockGuard<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedKeyedLockGuard")
            .finish_non_exhaustive()
    }
}

/// Drops one gate's reference to `key`'s mutex and removes the entry if
/// nobody else holds it.
///
/// Releasing this gate's reference before deciding lets the last of
/// several gates dropping at once see only the map's. An owned holder has a
/// second reference, in its mutex guard or its pending `lock_owned` future,
/// and drops it before its gate gets here. A new reference comes either
/// from the map, under the shard lock `remove_if` holds, or from one a
/// holder already has, so a count of 1 there means nobody holds the entry
/// and nobody can take it before it goes.
fn retire<K: Eq + Hash>(
    map: &DashMap<K, Arc<tokio::sync::Mutex<()>>>,
    key: &K,
    gate: &mut Option<Arc<tokio::sync::Mutex<()>>>,
) {
    gate.take();
    map.remove_if(key, |_, gate| Arc::strong_count(gate) == 1);
}

#[cfg(test)]
mod tests;

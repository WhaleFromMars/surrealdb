#![cfg(target_family = "wasm")]
use indxdb::Database;
use wasm_bindgen::prelude::*;
use wasm_bindgen_test::*;
wasm_bindgen_test_configure!(run_in_browser);

#[wasm_bindgen(
    inline_js = "export function resetTransactions() { if (!globalThis.originalTx) { globalThis.originalTx = IDBDatabase.prototype.transaction; IDBDatabase.prototype.transaction = function(...args) { globalThis.txCount++; return globalThis.originalTx.apply(this, args); }; } globalThis.txCount = 0; } export function transactions() { return globalThis.txCount; }"
)]
extern "C" {
    fn resetTransactions();
    fn transactions() -> u32;
}
fn key(n: u32) -> Vec<u8> {
    n.to_be_bytes().to_vec()
}

#[wasm_bindgen_test]
async fn reads_respect_writes_savepoints_and_cancellation() {
    let db = Database::new("wfcd-storage-correctness").await.unwrap();
    let mut tx = db.begin(true).await.unwrap();
    tx.set(key(1), vec![1]).await.unwrap();
    tx.set(key(3), vec![3]).await.unwrap();
    tx.commit().await.unwrap();
    let mut tx = db.begin(true).await.unwrap();
    assert_eq!(tx.get(key(1)).await.unwrap(), Some(vec![1]));
    assert_eq!(tx.get(key(2)).await.unwrap(), None);
    tx.set_savepoint().await.unwrap();
    tx.set(key(1), vec![9]).await.unwrap();
    tx.put(key(2), vec![2]).await.unwrap();
    tx.del(key(3)).await.unwrap();
    assert_eq!(tx.get(key(1)).await.unwrap(), Some(vec![9]));
    assert!(tx.exists(key(2)).await.unwrap());
    assert!(!tx.exists(key(3)).await.unwrap());
    tx.rollback_to_savepoint().await.unwrap();
    assert_eq!(tx.get(key(1)).await.unwrap(), Some(vec![1]));
    assert!(!tx.exists(key(2)).await.unwrap());
    assert_eq!(tx.get(key(3)).await.unwrap(), Some(vec![3]));
    assert!(tx.put(key(1), vec![5]).await.is_err());
    assert!(tx.putc(key(1), vec![5], Some(vec![9])).await.is_err());
    tx.putc(key(1), vec![5], Some(vec![1])).await.unwrap();
    tx.cancel().await.unwrap();
    assert_eq!(
        db.begin(false).await.unwrap().get(key(1)).await.unwrap(),
        Some(vec![1])
    );
}

#[wasm_bindgen_test]
async fn bulk_flush_and_read_ahead_bound_native_transactions() {
    let db = Database::new("wfcd-storage-bulk").await.unwrap();
    let mut tx = db.begin(true).await.unwrap();
    for n in 0..1024 {
        tx.set(key(n), key(n)).await.unwrap();
    }
    resetTransactions();
    tx.commit().await.unwrap();
    assert_eq!(transactions(), 1);
    let tx = db.begin(false).await.unwrap();
    resetTransactions();
    for n in 0..130 {
        assert_eq!(tx.get(key(n)).await.unwrap(), Some(key(n)));
    }
    assert!(transactions() <= 3);
    for n in (0..1024).step_by(65) {
        assert_eq!(tx.get(key(n)).await.unwrap(), Some(key(n)));
    }
    assert_eq!(tx.get(key(0)).await.unwrap(), Some(key(0)));
    resetTransactions();
    let rows = tx.scan(key(100)..key(300), 130).await.unwrap();
    assert_eq!(rows.len(), 130);
    assert_eq!(rows.first(), Some(&(key(100), key(100))));
    assert_eq!(rows.last(), Some(&(key(229), key(229))));
    assert_eq!(transactions(), 1);
    assert_eq!(tx.get(key(2048)).await.unwrap(), None);
}

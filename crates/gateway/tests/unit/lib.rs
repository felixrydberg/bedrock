use super::*;
use bedrock_lib::storage::memory::MemoryEngine;

fn damaged() -> Status {
    let mut status = Status::internal("corruption");
    status
        .metadata_mut()
        .insert("bedrock-local-error", "true".parse().unwrap());
    status
}

/// #90 / B-42: an unreadable `auth/keys` copy is replaced by an empty one and the join retried, so the Gateway rebuilds
/// it instead of exiting; any other join error is returned with the copy untouched.
#[test]
fn an_unreadable_keys_copy_is_replaced_and_other_join_errors_are_returned() {
    let keys = MemoryEngine::new(AUTH);
    keys.put(b"old", b"record").unwrap();
    let tries = std::cell::Cell::new(0);
    let joined = join_keys(&keys, || {
        tries.set(tries.get() + 1);
        if tries.get() == 1 {
            Err(damaged())
        } else {
            Ok(())
        }
    });
    assert!(joined.is_ok() && tries.get() == 2);
    assert_eq!(
        keys.get(b"old").unwrap(),
        None,
        "the damaged copy was replaced"
    );

    keys.put(b"kept", b"record").unwrap();
    let joined = join_keys(&keys, || -> Result<(), Status> {
        Err(Status::invalid_argument("bad member"))
    });
    assert!(joined.is_err());
    assert!(
        keys.get(b"kept").unwrap().is_some(),
        "an unrelated error leaves the copy"
    );
    assert!(join_keys(&keys, || -> Result<(), Status> { Err(damaged()) }).is_err());
}

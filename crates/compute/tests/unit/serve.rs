use bedrock_lib::kv::{Get, List, Write};

use super::*;

/// #223: a namespace's LISTs and writes are limited apart from each other and from other namespaces', a place is freed
/// when its holder drops it, and other operations take none.
#[test]
fn each_namespace_admits_its_own_lists_and_writes() {
    let admission = Admission::default();
    let list = Operation::List(List::default());
    let write = Operation::Write(Write::default());
    let get = Operation::Get(Get::default());
    let take = |namespace, operation| admission.place(namespace, Some(operation));

    let lists = [take("a", &list), take("a", &list)].map(Result::unwrap);
    assert_eq!(take("a", &list).err(), Some(kv::LISTS_BUSY));
    let writes = [take("a", &write), take("a", &write)].map(Result::unwrap);
    assert_eq!(take("a", &write).err(), Some(kv::WRITES_BUSY));
    assert!(take("b", &list).unwrap().is_some());
    assert!(take("b", &write).unwrap().is_some());
    assert!(take("a", &get).unwrap().is_none());

    drop(lists);
    assert!(take("a", &list).unwrap().is_some());
    drop(writes);
    assert!(admission.taken.lock().unwrap().is_empty());
}

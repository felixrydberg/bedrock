use super::*;

const HALF: u64 = 1 << 63;

#[test]
fn load_is_smoothed_per_sub_bucket_and_published_whole_until_settled() {
    let load = Load::default();
    // Nothing is counted before the node knows its ranges.
    load.record(5, 100);
    assert_eq!(load.measure(&[(0, 0)]), vec![vec![0]]);
    // One sixty-fourth of the space per sub-bucket: hash 3·2⁵⁸ is in the fourth.
    let hot = 3 << 58;
    load.record(hot, 100);
    assert_eq!(load.measure(&[(0, 0)]), vec![vec![50]]);
    load.record(hot, 100);
    assert_eq!(load.measure(&[(0, 0)]), vec![vec![75]]);
    load.record(hot, 100);
    let settled = load.measure(&[(0, 0)]);
    let mut expected = vec![0; LOAD_BUCKETS];
    expected[3] = 88;
    assert_eq!(settled, vec![expected]);
    // Without traffic the load halves every measure.
    assert_eq!(load.measure(&[(0, 0)])[0][3], 44);
}

#[test]
fn a_split_range_keeps_its_load_in_the_part_that_served_it() {
    let load = Load::default();
    load.measure(&[(0, 0)]);
    for _ in 0..SETTLE {
        load.record(HALF + 7, 64);
        load.measure(&[(0, 0)]);
    }
    load.record(HALF + 7, 64);
    // The lower half served nothing; the upper half inherits it all, and publishes only its total while it is new.
    let split = load.measure(&[(0, HALF), (HALF, 0)]);
    assert_eq!(split, vec![vec![0], vec![60]]);
    // Joined again, the range adds them up.
    assert_eq!(load.measure(&[(0, 0)]), vec![vec![30]]);
}

#[test]
fn a_hash_is_counted_in_the_sub_bucket_placement_cuts_around() {
    // A span narrower than its sub-buckets' rounding: edges 0, 1, 3, 4, 6, … of [0, 100).
    for hash in 0..100 {
        let i = bucket(0, 100, hash);
        assert!(
            edge(0, 100, i) <= u128::from(hash),
            "{hash} below sub-bucket {i}"
        );
        assert!(
            u128::from(hash) < edge(0, 100, i + 1),
            "{hash} above sub-bucket {i}"
        );
    }
    let top = u64::MAX;
    assert_eq!(bucket(HALF, 1 << 64, top), LOAD_BUCKETS - 1);
}

#[test]
fn a_new_range_publishes_its_inherited_total_even_when_thin_per_sub_bucket() {
    let load = Load::default();
    load.measure(&[(0, 0)]);
    for i in 0..LOAD_BUCKETS as u64 {
        load.record(i << 58, 1);
    }
    load.measure(&[(0, 0)]);
    // Each half inherits a quarter per old sub-bucket, an eighth per new one: rounded one by one, nothing.
    assert_eq!(
        load.measure(&[(0, HALF), (HALF, 0)]),
        vec![vec![8], vec![8]]
    );
}

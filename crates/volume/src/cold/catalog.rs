//! Range-database catalog split/merge planning and maintainer selection.

use bedrock_lib::placement::{Owner, State, intersection, overlaps, span_end};

use super::db::{Catalog, Generation};

/// What opening the database of span `[start, end)` takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Plan {
    /// The span has its own database.
    Open(Generation),
    /// A new database `db`, cloned from `sources` (each a database and the part of the span it serves; none for a new
    /// span), committed by storing `catalog`. When the span lies inside one database's span, `rest` clones the part
    /// above it into a database of its own, so no database ever serves two spans (a later merge could not take it
    /// twice: a clone takes each source once).
    Create {
        catalog: Catalog,
        db: Generation,
        sources: Vec<(Generation, u64, u64)>,
        rest: Option<(Generation, (Generation, u64, u64))>,
    },
}

/// How to open span `[start, end)` given `catalog`. `retired` means its own database was found retired, so it gets a
/// new one even though the catalog still names it.
pub fn plan(catalog: &Catalog, start: u64, end: u64, retired: bool) -> Plan {
    let overlapping: Vec<(u64, u64, Generation)> = catalog
        .spans
        .iter()
        .filter(|(s, (e, _))| overlaps((**s, *e), (start, end)))
        .map(|(s, (e, db))| (*s, *e, *db))
        .collect();
    if let [(s, e, db)] = overlapping[..]
        && !retired
        && (s, e, db.start, db.end) == (start, end, start, end)
    {
        return Plan::Open(db);
    }
    let db = Generation {
        start,
        end,
        generation: catalog.next,
    };
    let mut next = catalog.clone();
    next.next += 1;
    let mut sources = Vec::new();
    let mut rest = None;
    for (s, e, served) in overlapping {
        next.spans.remove(&s);
        // What lies outside the new span keeps reading the old database until its own range clones it, except a part
        // above while a part below keeps it too.
        if s < start {
            next.spans.insert(s, (start, served));
        }
        if span_end(e) > span_end(end) {
            let mut above = served;
            if s < start {
                above = Generation {
                    start: end,
                    end: e,
                    generation: next.next,
                };
                next.next += 1;
                rest = Some((above, (served, end, e)));
            }
            next.spans.insert(end, (e, above));
        }
        let (from, to) = intersection((s, e), (start, end));
        sources.push((served, from, to));
    }
    next.spans.insert(start, (end, db));
    Plan::Create {
        catalog: next,
        db,
        sources,
        rest,
    }
}

/// The database of `catalog` serving `hash`.
pub(super) fn serving(catalog: &Catalog, hash: u64) -> Option<Generation> {
    let (_, (end, db)) = catalog.spans.range(..=hash).next_back()?;
    (u128::from(hash) < span_end(*end)).then_some(*db)
}

/// The maintainer of a range: its first owner that is not populating.
pub fn maintainer(owners: &[Owner]) -> Option<&str> {
    owners
        .iter()
        .find(|o| o.state != State::Populating)
        .map(|o| o.node.as_str())
}

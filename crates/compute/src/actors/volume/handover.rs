use std::sync::Arc;
use std::time::Duration;

use bedrock_lib::actors::SLOTS;
use bedrock_lib::volume as pb;
use tokio::time::sleep;
use tonic::Status;

use super::host::Host;
use super::slot::{Error, HEARTBEAT, Slot, call, gather, quorum, slot_of, transient};
use super::writer::Writer;

/// How long [`handover`] waits for the old DC to flush the `MOVE`.
pub const HANDOVER_FLUSH: Duration = Duration::from_secs(60);

/// Where the actor's first `MOVE` is, and the alarm as of the flushed point, from the first slot that truncated it: S3
/// then holds it, since a slot truncates only after the flush is durable. `None` while no answering slot has; a slot's
/// explicit failure, when no slot answered with the `MOVE`, is returned rather than taken for an unflushed one.
pub async fn moved(
    host: &Host,
    actor: &pb::Actor,
    slots: &[Slot; SLOTS],
) -> Result<Option<(pb::LogEnd, Option<u64>)>, Error> {
    let reads = slots.iter().map(|slot| {
        let (peers, slot) = (host.peers.clone(), slot.clone());
        let request = pb::ReadRequest {
            actor: Some(actor.clone()),
            ..Default::default()
        };
        async move { call(&peers, &slot, |mut c| async move { c.read(request).await }).await }
    });
    let answers = gather(reads, |_| false).await;
    let mut failed = None;
    for (_, reply) in answers {
        match reply {
            Ok(reply) => {
                let slot = reply.answer.as_ref().map(slot_of).unwrap_or_default();
                if let Some(moved) = slot.moved {
                    return Ok(Some((moved, slot.flushed_alarm_ms)));
                }
            }
            Err(status) if !transient(&status) => failed = Some(status),
            Err(_) => {}
        }
    }
    failed.map_or(Ok(None), |status| Err(Error::Rpc(status)))
}

/// Imports `actor` into the `slots` of its new DC at `seq`, whose entry has `epoch`, with `alarm_ms` (S-17, `Import` in
/// `volume_dc.tla`): from the flushed `MOVE` of a DC change, or a restore's record. Done once two voting slots hold it;
/// the third may follow later. Repeating it is a no-op.
pub async fn import(
    host: &Host,
    actor: &pb::Actor,
    slots: &[Slot; SLOTS],
    (epoch, seq, alarm_ms): (u64, u64, Option<u64>),
    version: u64,
) -> Result<(), Error> {
    let imports = slots.iter().map(|slot| {
        let (peers, slot) = (host.peers.clone(), slot.clone());
        let request = pb::ImportRequest {
            actor: Some(actor.clone()),
            epoch,
            seq,
            alarm_ms,
            version,
        };
        async move {
            call(
                &peers,
                &slot,
                |mut c| async move { c.import(request).await },
            )
            .await
        }
    });
    let answers = gather(imports, |_| false).await;
    if quorum(&answers) >= 2 {
        return Ok(());
    }
    Err(Error::Unavailable(
        "fewer than two slots of the new DC took the import".into(),
    ))
}

/// Moves `actor` from its `old` DC's slots to its `new` DC's (S-17, `docs/spec/volume_dc.tla`): commits `MOVE` in the
/// old DC, waits until S3 holds it, then imports the new DC's slots at the log's first `MOVE`, which an earlier
/// handover may have committed. Every import starts at that one point, so the new slots agree. From the first `MOVE`
/// on, the old DC never serves the actor; the new DC serves it once imported. Safe to repeat after any failure;
/// returns the imported point as (epoch, sequence). A new DC whose slots held the actor before is refused before any
/// `MOVE` commits (see [`importable`]).
pub async fn handover(
    host: Arc<Host>,
    actor: &pb::Actor,
    old: [Slot; SLOTS],
    new: &[Slot; SLOTS],
    version: u64,
) -> Result<(u64, u64), Error> {
    let earlier = moved(&host, actor, &old).await?;
    let point = earlier.map(|(first, alarm_ms)| pb::Import {
        epoch: first.epoch,
        seq: first.seq,
        alarm_ms,
    });
    importable(&host, actor, new, point).await?;
    Writer::move_out(host.clone(), actor.clone(), old.clone(), version).await?;
    let deadline = bedrock_lib::monotonic_now() + HANDOVER_FLUSH;
    let (first, alarm_ms) = loop {
        if let Some(found) = moved(&host, actor, &old).await? {
            break found;
        }
        if bedrock_lib::monotonic_now() >= deadline {
            return Err(Error::Unavailable(
                "the old DC did not flush the MOVE in time".into(),
            ));
        }
        sleep(HEARTBEAT).await;
    };
    import(
        &host,
        actor,
        new,
        (first.epoch, first.seq, alarm_ms),
        version,
    )
    .await?;
    Ok((first.epoch, first.seq))
}

/// Checks, before any `MOVE` commits, that two of the new DC's `slots` can take the import at `point` (the first `MOVE`
/// of an earlier attempt, `None` for a first one): each votes and is blank or already imported there; a repaired slot
/// is imported as a follower but counts towards no quorum, so it is left out here too. A slot that held the actor
/// before, as when it returns to a DC it left, refuses any other import, so the handover stops here, with the actor still
/// served by its old DC, instead of leaving it fenced there and unimportable here.
async fn importable(
    host: &Host,
    actor: &pb::Actor,
    slots: &[Slot; SLOTS],
    point: Option<pb::Import>,
) -> Result<(), Error> {
    let reads = slots.iter().map(|slot| {
        let (peers, slot) = (host.peers.clone(), slot.clone());
        let request = pb::ReadRequest {
            actor: Some(actor.clone()),
            ..Default::default()
        };
        async move { call(&peers, &slot, |mut c| async move { c.read(request).await }).await }
    });
    let (mut fit, mut held) = (0, 0);
    for (_, reply) in gather(reads, |_| false).await {
        let Some(answer) = reply.ok().and_then(|r| r.answer) else {
            continue;
        };
        let slot = slot_of(&answer);
        let blank = slot.imported.is_none()
            && slot.epoch == 0
            && slot.reserved == 0
            && slot.end.is_none()
            && slot.moved.is_none();
        if blank || (slot.imported.is_some() && slot.imported == point) {
            fit += usize::from(slot.voting);
        } else if slot.imported.is_none() || point.is_some() {
            held += 1;
        }
        // Not voting, or imported while no old slot that answered names the first `MOVE`: unknown until later.
    }
    if fit >= 2 {
        Ok(())
    } else if fit + (SLOTS - fit - held) >= 2 {
        Err(Error::Unavailable(
            "too few slots of the new DC answered".into(),
        ))
    } else {
        Err(Error::Rpc(Status::failed_precondition(
            "the new DC's slots held the actor before; a return to a DC it left is not supported",
        )))
    }
}

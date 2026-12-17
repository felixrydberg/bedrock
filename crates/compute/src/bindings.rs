//! Bindings, checked outside the sandbox (`statefull/v2.md` §8). A Worker's call to an actor leaves this host for one of
//! its own cell's Gateways on the internal listener, which routes it to the holder (#116 / S-08, §6 step 1).

use bedrock_lib::client::Client;
use bedrock_lib::volume as pb;
use tonic::Status;

/// Sends `payload` to `actor` through this cell's Gateway and returns the actor's answer. A failed call is not sent again:
/// the event may have run. It fetches a newer Gateway table for the caller's retry, which also skips a Gateway whose
/// breaker opened.
pub async fn call(client: &Client, actor: pb::Actor, payload: Vec<u8>) -> Result<Vec<u8>, Status> {
    let request = pb::InvokeRequest {
        actor: Some(actor),
        payload,
        host: String::new(),
        alarm_ms: None,
        socket: None,
    };
    let reply = client.invoke_actor(request).await?;
    if reply.code != 0 {
        return Err(Status::new(reply.code.into(), reply.message));
    }
    Ok(reply.payload)
}

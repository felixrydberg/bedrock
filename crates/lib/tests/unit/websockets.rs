use super::*;

#[test]
fn externally_supplied_limits_cannot_overflow_runtime_budgets() {
    Limits::default().validate().unwrap();
    let mut largest_attachment = Limits {
        attachment_bytes: SNAPSHOT_BYTES - SNAPSHOT_OVERHEAD,
        effect_bytes: SNAPSHOT_BYTES,
        ..Limits::default()
    };
    largest_attachment.validate().unwrap();
    largest_attachment.attachment_bytes += 1;
    assert!(largest_attachment.validate().is_err());
    let mut rounding = Limits {
        callback_ms: 1,
        callback_concurrency: 1,
        roster: 2,
        ..Limits::default()
    };
    assert_eq!(
        rounding.validate().unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    rounding.callback_ms = 2;
    assert!(rounding.validate().is_err());
    rounding.callback_ms = 3;
    rounding.validate().unwrap();
    for invalid in [
        Limits {
            queue_messages: usize::MAX,
            ..Limits::default()
        },
        Limits {
            total_queue_bytes: usize::MAX,
            ..Limits::default()
        },
        Limits {
            callback_ms: u64::MAX,
            ..Limits::default()
        },
        Limits {
            recovery_ms: u64::MAX,
            ..Limits::default()
        },
        Limits {
            effects: 0,
            ..Limits::default()
        },
    ] {
        assert_eq!(
            invalid.validate().unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[test]
fn socket_messages_preserve_text_binary_and_size_boundaries() {
    let limits = Limits {
        frame_bytes: 3,
        ..Limits::default()
    };
    limits
        .frame(&pb::SocketFrame {
            data: vec![255; 3],
            text: false,
        })
        .unwrap();
    assert_eq!(
        limits
            .frame(&pb::SocketFrame {
                data: vec![255],
                text: true
            })
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        limits
            .frame(&pb::SocketFrame {
                data: vec![0; 4],
                text: false
            })
            .unwrap_err()
            .code(),
        tonic::Code::ResourceExhausted
    );
    close(&pb::SocketClose {
        code: 1000,
        reason: "done".into(),
    })
    .unwrap();
    assert!(
        close(&pb::SocketClose {
            code: 1006,
            reason: String::new()
        })
        .is_err()
    );
}

#[test]
fn tags_have_cloudflares_limits() {
    tags(&vec!["é".repeat(256); 10]).unwrap();
    assert!(tags(&vec![String::new(); 11]).is_err());
    // Two UTF-16 units each.
    assert!(tags(&["😀".repeat(129)]).is_err());
}

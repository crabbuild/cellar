// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
use super::*;

fn prepared(action: Action) -> (u64, Batch) {
    match action {
        Action::Prepare(batch, value) => (batch, value),
        _ => panic!("prepare expected"),
    }
}

#[test]
fn prepares_carry_frames_in_order_with_their_opens_and_pair() -> Result<(), TransportError> {
    let batch = Batch {
        opens: vec![(7, [1; 16])],
        frames: vec![
            (7, WsOut::Text("hello".into())),
            (8, WsOut::Binary(vec![0, 255])),
            (7, WsOut::Close(1000, "bye".into())),
        ],
        auto_response: Some(Some(("ping".into(), "pong".into()))),
    };
    let (head, body) = encode_action(Action::Prepare(5, batch))?;
    let (id, decoded) = prepared(decode_action(head, &body)?);
    assert_eq!(id, 5);
    assert_eq!(decoded.opens, [(7, [1; 16])]);
    assert_eq!(decoded.targets(), [7, 8]);
    assert!(matches!(&decoded.frames[0], (7, WsOut::Text(text)) if text == "hello"));
    assert!(matches!(&decoded.frames[1], (8, WsOut::Binary(data)) if data == &[0, 255]));
    assert!(matches!(&decoded.frames[2], (7, WsOut::Close(1000, reason)) if reason == "bye"));
    assert_eq!(
        decoded.auto_response,
        Some(Some(("ping".into(), "pong".into())))
    );
    let (head, body) = encode_action(Action::Prepare(
        6,
        Batch {
            auto_response: Some(None),
            ..Batch::default()
        },
    ))?;
    assert_eq!(
        prepared(decode_action(head, &body)?).1.auto_response,
        Some(None),
        "clearing the pair is distinct from leaving it unchanged"
    );
    Ok(())
}

#[test]
fn truncated_or_malformed_bodies_are_refused() -> Result<(), TransportError> {
    let batch = Batch {
        frames: vec![(7, WsOut::Text("hello".into()))],
        ..Batch::default()
    };
    let (_, body) = encode_action(Action::Prepare(1, batch))?;
    for end in 1..body.len() {
        let head = Head::Prepare {
            batch: 1,
            opens: Vec::new(),
            pair: None,
        };
        assert!(decode_action(head, &body[..end]).is_err());
    }
    let mut kind = body.clone();
    kind[8] = 9;
    let head = Head::Prepare {
        batch: 1,
        opens: Vec::new(),
        pair: None,
    };
    assert!(decode_action(head, &kind).is_err(), "unknown frame kind");
    let mut zero = body;
    zero[..8].fill(0);
    let head = Head::Prepare {
        batch: 1,
        opens: Vec::new(),
        pair: None,
    };
    assert!(decode_action(head, &zero).is_err(), "zero session id");
    assert!(
        decode_action(Head::Release { batch: 1 }, &[1]).is_err(),
        "a release has no body"
    );
    assert!(decode_action(Head::Probe { pair: None }, &[0; 9]).is_err());
    let oversized = "x".repeat(crate::storage::websocket_sessions::MAX_AUTO_RESPONSE_BYTES + 1);
    assert!(decode_action(
        Head::Probe {
            pair: Some((oversized, "pong".into()))
        },
        &[]
    )
    .is_err());
    Ok(())
}

#[test]
fn probes_and_held_lists_round_trip_within_their_bounds() -> Result<(), TransportError> {
    let (head, body) = encode_action(Action::Probe(vec![3, 9], None))?;
    let Action::Probe(ids, pair) = decode_action(head, &body)? else {
        panic!("probe expected")
    };
    assert_eq!((ids, pair), (vec![3, 9], None));
    let too_many = (1..=crate::ws_shared::MAX_BATCH_IDS as u64 + 1).collect();
    assert!(matches!(
        encode_action(Action::Probe(too_many, None)),
        Err(TransportError::Limit)
    ));
    let held = vec![(3, Some(12.5)), (9, None)];
    assert_eq!(decode_held(&encode_held(&held))?, held);
    let mut infinite = encode_held(&[(3, Some(1.0))]);
    infinite[9..].copy_from_slice(&f64::NAN.to_bits().to_be_bytes());
    assert!(decode_held(&infinite).is_err(), "times are finite");
    assert!(decode_held(&[0; 16]).is_err());
    Ok(())
}

#[test]
fn renewals_carry_only_bounded_ids() -> Result<(), TransportError> {
    let (head, body) = encode_action(Action::Renew(vec![4, 11]))?;
    assert!(matches!(head, Head::Renew));
    let Action::Renew(ids) = decode_action(head, &body)? else {
        panic!("renewal expected")
    };
    assert_eq!(ids, [4, 11]);
    let too_many = (1..=crate::ws_shared::MAX_BATCH_IDS as u64 + 1).collect();
    assert!(matches!(
        encode_action(Action::Renew(too_many)),
        Err(TransportError::Limit)
    ));
    assert!(
        decode_action(Head::Renew, &[0; 7]).is_err(),
        "a renewal body is whole ids"
    );
    let oversized = vec![0; (crate::ws_shared::MAX_BATCH_IDS + 1) * 8];
    assert!(decode_action(Head::Renew, &oversized).is_err());
    Ok(())
}

#[test]
fn oversized_batches_refuse_before_any_exchange() {
    let batch = Batch {
        frames: vec![(7, WsOut::Binary(vec![0; MAX_REQUEST_BODY]))],
        ..Batch::default()
    };
    assert!(matches!(
        encode_action(Action::Prepare(1, batch)),
        Err(TransportError::Limit)
    ));
}

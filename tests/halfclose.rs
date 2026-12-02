use std::collections::VecDeque;
use streambraid::codec::{Frame, Packet};
use streambraid::session::{Connection, ConnectionEvent, SessionConfig};
use streambraid::ProtocolError;

/// Pumps both connections while optionally dropping specific outbound packet
/// numbers from `left`. Every datagram is delivered at most once per queue
/// entry, so retransmissions travel the same path as original frames.
fn pump_with_drops(
    left: &mut Connection,
    right: &mut Connection,
    drop_packets: &[u64],
    iterations: usize,
    mut now: u64,
) {
    let mut left_to_right = VecDeque::new();
    let mut right_to_left = VecDeque::new();
    for _ in 0..iterations {
        if let Some(datagram) = left.poll_transmit(now).unwrap() {
            let number = Packet::decode(&datagram).unwrap().header.packet_number;
            if !drop_packets.contains(&number) {
                left_to_right.push_back(datagram);
            }
        }
        if let Some(datagram) = right.poll_transmit(now + 1_000).unwrap() {
            right_to_left.push_back(datagram);
        }
        if let Some(datagram) = left_to_right.pop_front() {
            right.receive_datagram(&datagram, now + 2_000).unwrap();
        }
        if let Some(datagram) = right_to_left.pop_front() {
            left.receive_datagram(&datagram, now + 3_000).unwrap();
        }
        now += 100_000;
    }
}

fn pair() -> (Connection, Connection) {
    let config = SessionConfig::default();
    (
        Connection::new(41, config.clone()),
        Connection::new(41, config),
    )
}

/// Returns the packet number of the FIN-bearing frame produced for one small
/// finished stream. Both the probe and the real run execute the identical
/// call sequence, so the number is reproducible.
fn fin_packet_number() -> u64 {
    let (mut sender, _receiver) = pair();
    sender.open_stream().unwrap();
    sender.write_stream(0, b"hello").unwrap();
    sender.finish_stream(0).unwrap();
    let mut found = None;
    while let Some(datagram) = sender.poll_transmit(0).unwrap() {
        let packet = Packet::decode(&datagram).unwrap();
        if packet.frames.iter().any(|frame| match frame {
            Frame::Stream(stream) => stream.fin,
            _ => false,
        }) {
            found = Some(packet.header.packet_number);
        }
    }
    found.expect("a FIN-bearing packet is sent")
}

#[test]
fn lost_fin_is_retransmitted_and_stream_still_finishes() {
    let fin_packet = fin_packet_number();

    let (mut left, mut right) = pair();
    let stream = left.open_stream().unwrap();
    left.write_stream(stream, b"hello").unwrap();
    left.finish_stream(stream).unwrap();
    pump_with_drops(&mut left, &mut right, &[fin_packet], 400, 0);

    let read = right.read_stream(stream, 64).unwrap();
    assert_eq!(read.data, b"hello");
    assert!(read.finished, "retransmitted FIN must finish the stream");
    assert_eq!(read.reset_code, None);
}

#[test]
fn duplicate_fin_frames_keep_one_final_size() {
    let (_, mut right) = pair();
    let stream = 0;
    let fin = Frame::Stream(streambraid::codec::StreamFrame {
        stream_id: stream,
        offset: 0,
        fin: true,
        data: b"abc".to_vec(),
    });
    let packet = Packet::new(41, 0, vec![fin.clone()]).encode().unwrap();
    right.receive_datagram(&packet, 0).unwrap();
    // Deliver the identical FIN-bearing packet twice.
    right.receive_datagram(&packet, 10).unwrap();
    let read = right.read_stream(stream, 64).unwrap();
    assert_eq!(read.data, b"abc");
    assert!(read.finished);

    // A FIN claiming a different final size is a protocol error and leaves the
    // recorded size untouched.
    let conflicting = Packet::new(
        41,
        1,
        vec![Frame::Stream(streambraid::codec::StreamFrame {
            stream_id: stream,
            offset: 3,
            fin: true,
            data: b"x".to_vec(),
        })],
    )
    .encode()
    .unwrap();
    assert!(matches!(
        right.receive_datagram(&conflicting, 20),
        Err(ProtocolError::FinalSizeChanged { .. })
    ));
    let again = right.read_stream(stream, 64).unwrap();
    assert!(again.finished);
    assert_eq!(again.reset_code, None);
}

#[test]
fn local_fin_does_not_stop_inbound_data_on_same_stream() {
    let (mut left, mut right) = pair();
    let stream = left.open_stream().unwrap();
    left.write_stream(stream, b"ping").unwrap();
    left.finish_stream(stream).unwrap();
    pump_with_drops(&mut left, &mut right, &[], 200, 0);

    let inbound = right.read_stream(stream, 64).unwrap();
    assert_eq!(inbound.data, b"ping");
    assert!(inbound.finished);

    // Right now answers on its own send direction of the same identity.
    right.write_stream(stream, b"pong-payload").unwrap();
    right.finish_stream(stream).unwrap();
    pump_with_drops(&mut left, &mut right, &[], 200, 50_000_000);

    let mut collected = Vec::new();
    loop {
        let read = left.read_stream(stream, 64).unwrap();
        let done = read.finished;
        collected.extend(read.data);
        if done {
            break;
        }
    }
    assert_eq!(collected, b"pong-payload");
}

#[test]
fn reset_in_one_direction_leaves_the_other_direction_intact() {
    let (mut left, mut right) = pair();
    let stream = left.open_stream().unwrap();
    left.write_stream(stream, b"partial").unwrap();
    left.reset_stream(stream, 13).unwrap();
    pump_with_drops(&mut left, &mut right, &[], 200, 0);

    assert!(matches!(
        right.read_stream(stream, 64),
        Err(ProtocolError::StreamReset { code: 13, .. })
    ));

    // The reverse direction still carries a full, cleanly finished delivery.
    right.write_stream(stream, b"reverse").unwrap();
    right.finish_stream(stream).unwrap();
    pump_with_drops(&mut left, &mut right, &[], 200, 50_000_000);

    let mut collected = Vec::new();
    loop {
        let read = left.read_stream(stream, 64).unwrap();
        let done = read.finished;
        collected.extend(read.data);
        if done {
            break;
        }
    }
    assert_eq!(collected, b"reverse");
}

#[test]
fn reclaim_returns_credit_accounts_only_after_both_terminals() {
    let (mut left, mut right) = pair();
    let first = left.open_stream().unwrap();
    let second = left.open_stream().unwrap();
    left.write_stream(first, b"a").unwrap();
    left.finish_stream(first).unwrap();
    left.write_stream(second, b"bb").unwrap();
    // Second stream stays open on the send side.
    pump_with_drops(&mut left, &mut right, &[], 300, 0);
    assert_eq!(right.read_stream(first, 64).unwrap().data, b"a");
    pump_with_drops(&mut left, &mut right, &[], 300, 60_000_000);

    let removed_right = right.reclaim_finished_streams();
    let removed_left = left.reclaim_finished_streams();
    assert_eq!(removed_right, 1);
    assert_eq!(removed_left, 1);
    // The half-open stream identity is retained.
    assert_eq!(left.active_stream_count(), 1);
    assert_eq!(right.active_stream_count(), 1);
    assert!(left.stream_ids().contains(&second));
}

#[test]
fn reset_then_fin_on_wire_keeps_reset_and_connection_alive() {
    let (_, mut right) = pair();
    let stream = 7;
    let reset = Packet::new(
        41,
        0,
        vec![Frame::ResetStream {
            stream_id: stream,
            code: 3,
            final_size: 4,
        }],
    )
    .encode()
    .unwrap();
    right.receive_datagram(&reset, 0).unwrap();
    let late_fin = Packet::new(
        41,
        1,
        vec![Frame::Stream(streambraid::codec::StreamFrame {
            stream_id: stream,
            offset: 0,
            fin: true,
            data: b"abcd".to_vec(),
        })],
    )
    .encode()
    .unwrap();
    // Post-reset data is rejected at the stream boundary, not the connection.
    assert!(matches!(
        right.receive_datagram(&late_fin, 10),
        Err(ProtocolError::StreamReset { code: 3, .. })
    ));
    assert_eq!(right.state(), &streambraid::session::ConnectionState::Active);

    // Other streams continue to work on a fresh connection pair.
    let (mut more_left, mut more_right) = pair();
    let other = more_left.open_stream().unwrap();
    more_left.write_stream(other, b"still-good").unwrap();
    more_left.finish_stream(other).unwrap();
    pump_with_drops(&mut more_left, &mut more_right, &[], 200, 0);
    assert_eq!(
        more_right.read_stream(other, 64).unwrap().data,
        b"still-good"
    );
}

#[test]
fn duplicate_reset_stream_frames_are_idempotent() {
    let (_, mut right) = pair();
    let stream = 9;
    let reset = Packet::new(
        41,
        0,
        vec![Frame::ResetStream {
            stream_id: stream,
            code: 4,
            final_size: 16,
        }],
    )
    .encode()
    .unwrap();
    right.receive_datagram(&reset, 0).unwrap();
    right.receive_datagram(&reset, 10).unwrap();
    let resets = right
        .drain_events()
        .into_iter()
        .filter(|event| {
            matches!(
                event,
                ConnectionEvent::StreamReset { stream_id: sid, .. } if *sid == stream
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(resets.len(), 1, "duplicate reset must emit one event");
    assert!(matches!(
        right.read_stream(stream, 64),
        Err(ProtocolError::StreamReset { code: 4, .. })
    ));
}

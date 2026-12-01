#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use anvil_types::{
    ClusterId, CodecError, GroupId, MAX_FRAME_PAYLOAD_LEN, MAX_PEER_BATCH_MESSAGES,
    MAX_PEER_HELLO_GROUPS, NodeId, PEER_FRAME_HEADER_LEN, PEER_FRAME_MAGIC,
    PEER_PROTOCOL_VERSION_1, PeerChannelKind, PeerFrame, PeerFrameHeader, PeerFrameKind, PeerHello,
    decode_message_batch, encode_message_batch,
};
use bytes::Bytes;

#[test]
fn test_peer_frame_roundtrip_and_group_id() {
    let mut buf = Vec::new();
    PeerFrame::encode(
        PeerFrameKind::MessageBatch,
        GroupId::from_raw(0),
        b"payload-0",
        &mut buf,
    )
    .expect("encode");
    PeerFrame::encode(
        PeerFrameKind::Hello,
        GroupId::from_raw(7),
        b"payload-7",
        &mut buf,
    )
    .expect("encode");

    let mut slice = &buf[..];
    let f1 = PeerFrame::decode_from_slice(&mut slice).expect("decode slice 1");
    assert_eq!(f1.header.group_id, GroupId::from_raw(0));
    assert_eq!(f1.header.frame_kind, PeerFrameKind::MessageBatch.as_u16());
    assert_eq!(f1.payload.as_ref(), b"payload-0");

    let f2 = PeerFrame::decode_from_slice(&mut slice).expect("decode slice 2");
    assert_eq!(f2.header.group_id, GroupId::from_raw(7));
    assert_eq!(f2.header.frame_kind, PeerFrameKind::Hello.as_u16());
    assert_eq!(f2.payload.as_ref(), b"payload-7");
    assert_eq!(slice, []);

    let mut bytes = Bytes::from(buf);
    let b1 = PeerFrame::decode_from_bytes(&mut bytes).expect("decode bytes 1");
    let b2 = PeerFrame::decode_from_bytes(&mut bytes).expect("decode bytes 2");
    assert_eq!(b1, f1);
    assert_eq!(b2, f2);
    assert_eq!(bytes.len(), 0);
}

#[test]
fn test_peer_frame_header_and_crc_rejections() {
    assert_eq!(PeerChannelKind::from_u8(1), Some(PeerChannelKind::Priority));
    assert_eq!(PeerChannelKind::from_u8(2), Some(PeerChannelKind::Bulk));
    assert_eq!(PeerChannelKind::from_u8(9), None);
    assert_eq!(PeerFrameKind::from_u16(1), Some(PeerFrameKind::Hello));
    assert_eq!(
        PeerFrameKind::from_u16(2),
        Some(PeerFrameKind::MessageBatch)
    );
    assert_eq!(PeerFrameKind::from_u16(3), None);

    let mut empty = &[][..];
    assert!(matches!(
        PeerFrameHeader::decode(&mut empty),
        Err(CodecError::UnexpectedEof { .. })
    ));
    let mut empty_bytes = Bytes::new();
    assert!(matches!(
        PeerFrame::decode_from_bytes(&mut empty_bytes),
        Err(CodecError::UnexpectedEof { .. })
    ));

    let mut valid = Vec::new();
    PeerFrame::encode(
        PeerFrameKind::Hello,
        GroupId::from_raw(0),
        b"hello",
        &mut valid,
    )
    .expect("encode");

    // Corrupt magic.
    let mut bad_magic = valid.clone();
    bad_magic[0] = b'X';
    assert!(matches!(
        PeerFrame::decode_from_slice(&mut &bad_magic[..]),
        Err(CodecError::InvalidMagic { .. })
    ));

    // Bad version.
    let mut bad_ver = valid.clone();
    bad_ver[4..6].copy_from_slice(&9u16.to_le_bytes());
    assert_eq!(
        PeerFrame::decode_from_slice(&mut &bad_ver[..]),
        Err(CodecError::UnsupportedVersion(9))
    );

    // Unknown frame kind.
    let mut bad_kind = valid.clone();
    bad_kind[6..8].copy_from_slice(&99u16.to_le_bytes());
    assert_eq!(
        PeerFrame::decode_from_slice(&mut &bad_kind[..]),
        Err(CodecError::UnknownFrameType(99))
    );

    // Oversize payload length in header.
    let mut oversize = valid.clone();
    oversize[16..20].copy_from_slice(&(MAX_FRAME_PAYLOAD_LEN + 1).to_le_bytes());
    assert!(matches!(
        PeerFrame::decode_from_slice(&mut &oversize[..]),
        Err(CodecError::PayloadTooLarge { .. })
    ));

    // Truncated payload.
    let mut trunc_slice = &valid[..valid.len() - 1];
    assert!(matches!(
        PeerFrame::decode_from_slice(&mut trunc_slice),
        Err(CodecError::UnexpectedEof { .. })
    ));
    let mut trunc_bytes = Bytes::copy_from_slice(&valid[..PEER_FRAME_HEADER_LEN]);
    assert!(matches!(
        PeerFrame::decode_from_bytes(&mut trunc_bytes),
        Err(CodecError::UnexpectedEof { .. })
    ));

    // Checksum mismatch on both slice and bytes paths.
    let mut bad_crc = valid.clone();
    let last = bad_crc.len() - 1;
    bad_crc[last] ^= 0xFF;
    assert!(matches!(
        PeerFrame::decode_from_slice(&mut &bad_crc[..]),
        Err(CodecError::ChecksumMismatch { .. })
    ));
    let mut bad_crc_bytes = Bytes::from(bad_crc);
    assert!(matches!(
        PeerFrame::decode_from_bytes(&mut bad_crc_bytes),
        Err(CodecError::ChecksumMismatch { .. })
    ));

    // Oversize payload on encode.
    let huge = vec![0u8; (MAX_FRAME_PAYLOAD_LEN as usize) + 1];
    let mut out = Vec::new();
    assert!(matches!(
        PeerFrame::encode(
            PeerFrameKind::MessageBatch,
            GroupId::from_raw(0),
            &huge,
            &mut out
        ),
        Err(CodecError::PayloadTooLarge { .. })
    ));
    assert_eq!(PEER_FRAME_MAGIC, *b"ANVP");
}

#[test]
fn test_peer_hello_roundtrip_and_rejections() {
    let hello = PeerHello {
        cluster_id: ClusterId::from_raw(42),
        node_id: NodeId::new(3).expect("node"),
        protocol_version: PEER_PROTOCOL_VERSION_1,
        channel_kind: PeerChannelKind::Priority,
        group_ids: vec![GroupId::from_raw(0)],
    };
    let mut buf = Vec::new();
    hello.encode(&mut buf).expect("encode");
    let decoded = PeerHello::decode(&mut &buf[..]).expect("decode");
    assert_eq!(decoded, hello);

    // Truncation at every prefix fails cleanly.
    for len in 0..buf.len() {
        assert!(PeerHello::decode(&mut &buf[..len]).is_err());
    }

    // Trailing data fails.
    let mut trailing = buf.clone();
    trailing.push(0);
    assert_eq!(
        PeerHello::decode(&mut &trailing[..]),
        Err(CodecError::TrailingData(1))
    );

    // Zero node id fails.
    let mut zero_node = buf.clone();
    zero_node[8..16].copy_from_slice(&0u64.to_le_bytes());
    assert_eq!(
        PeerHello::decode(&mut &zero_node[..]),
        Err(CodecError::ZeroNodeId)
    );

    // Unknown channel kind fails.
    let mut bad_chan = buf.clone();
    bad_chan[18] = 9;
    assert_eq!(
        PeerHello::decode(&mut &bad_chan[..]),
        Err(CodecError::UnknownChannelKind(9))
    );

    // Too many groups rejected on encode and decode.
    let too_many_hello = PeerHello {
        cluster_id: ClusterId::from_raw(1),
        node_id: NodeId::new(1).expect("node"),
        protocol_version: PEER_PROTOCOL_VERSION_1,
        channel_kind: PeerChannelKind::Bulk,
        group_ids: vec![GroupId::from_raw(0); MAX_PEER_HELLO_GROUPS + 1],
    };
    assert!(matches!(
        too_many_hello.encode(&mut Vec::new()),
        Err(CodecError::PayloadTooLarge { .. })
    ));
    let mut too_many_raw = buf;
    too_many_raw[19..21]
        .copy_from_slice(&(u16::try_from(MAX_PEER_HELLO_GROUPS + 1).unwrap()).to_le_bytes());
    assert!(matches!(
        PeerHello::decode(&mut &too_many_raw[..]),
        Err(CodecError::PayloadTooLarge { .. })
    ));
}

#[test]
fn test_message_batch_roundtrip_and_bounds() {
    let msgs = [b"alpha".as_slice(), b"beta".as_slice(), b"".as_slice()];
    let mut batch_buf = Vec::new();
    encode_message_batch(&msgs, &mut batch_buf).expect("encode batch");

    let mut out = Vec::new();
    decode_message_batch(Bytes::from(batch_buf.clone()), &mut out).expect("decode batch");
    assert_eq!(out.len(), 3);
    assert_eq!(out[0].as_ref(), b"alpha");
    assert_eq!(out[1].as_ref(), b"beta");
    assert_eq!(out[2].as_ref(), b"");

    // Empty input and truncated inputs fail.
    assert!(decode_message_batch(Bytes::new(), &mut out).is_err());
    assert!(
        decode_message_batch(
            Bytes::copy_from_slice(&batch_buf[..batch_buf.len() - 1]),
            &mut out
        )
        .is_err()
    );

    // Trailing byte rejected.
    let mut trailing = batch_buf;
    trailing.push(1);
    assert_eq!(
        decode_message_batch(Bytes::from(trailing), &mut out),
        Err(CodecError::TrailingData(1))
    );

    // Over count rejected without huge allocation.
    let too_many = vec![b"x".as_slice(); MAX_PEER_BATCH_MESSAGES + 1];
    assert!(matches!(
        encode_message_batch(&too_many, &mut Vec::new()),
        Err(CodecError::PayloadTooLarge { .. })
    ));
    let mut bad_count = Vec::new();
    bad_count
        .extend_from_slice(&(u32::try_from(MAX_PEER_BATCH_MESSAGES + 1).unwrap()).to_le_bytes());
    assert!(matches!(
        decode_message_batch(Bytes::from(bad_count), &mut out),
        Err(CodecError::PayloadTooLarge { .. })
    ));
}

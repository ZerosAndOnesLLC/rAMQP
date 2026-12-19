//! The length-delimited AMQP frame codec and the buffered [`FramedTransport`].
//!
//! Encoding is single-pass: the 4-byte size is written as a placeholder, the
//! performative is serialized exactly once, and the size is backpatched — the
//! `fe2o3-amqp` "re-serialize to probe size" pattern is never used. Decoding is
//! zero-copy: the frame body is a [`Bytes`] slice of the read buffer.

use std::future::Future;
use std::io::IoSlice;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::io::AsyncReadExt;

use crate::codec::{Decode, Encode};
use crate::error::{ConnectError, ErrorKind};
use crate::types::performatives::Performative;
use crate::types::sasl::SaslFrame;

use super::IoStream;

/// Frame type byte for an AMQP frame.
pub const FRAME_TYPE_AMQP: u8 = 0x00;
/// Frame type byte for a SASL frame.
pub const FRAME_TYPE_SASL: u8 = 0x01;
/// The fixed frame header length (size + doff + type + channel).
pub const FRAME_HEADER_LEN: usize = 8;

/// The decoded body of a frame.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum FrameBody {
    /// An AMQP performative with an optional trailing payload (transfer body).
    Amqp(Performative, Option<Bytes>),
    /// A SASL negotiation frame.
    Sasl(SaslFrame),
    /// An empty (heartbeat / keepalive) frame.
    Empty,
}

/// A decoded AMQP or SASL frame.
#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
    /// The connection channel (0 for SASL frames).
    pub channel: u16,
    /// The frame body.
    pub body: FrameBody,
}

/// Encode an AMQP frame header + performative, backpatching the frame size to
/// include `trailing` payload bytes that are *not* written into `buf` (they are
/// written separately — e.g. as a gathered body segment in a vectored flush).
fn encode_amqp_header(
    buf: &mut BytesMut,
    channel: u16,
    performative: &Performative,
    trailing: usize,
) {
    let size_pos = buf.len();
    buf.put_u32(0); // size placeholder
    buf.put_u8(2); // doff = 2 words (8 bytes), no extended header
    buf.put_u8(FRAME_TYPE_AMQP);
    buf.put_u16(channel);
    performative.encode(buf); // serialized exactly once
    let size = (buf.len() - size_pos + trailing) as u32;
    buf[size_pos..size_pos + 4].copy_from_slice(&size.to_be_bytes());
}

/// Encode one AMQP frame (single-pass, backpatched size), payload inline.
pub fn encode_amqp_frame(
    buf: &mut BytesMut,
    channel: u16,
    performative: &Performative,
    payload: Option<&[u8]>,
) {
    encode_amqp_header(buf, channel, performative, payload.map_or(0, |p| p.len()));
    if let Some(p) = payload {
        buf.put_slice(p);
    }
}

/// Encode one SASL frame.
pub fn encode_sasl_frame(buf: &mut BytesMut, frame: &SaslFrame) {
    let size_pos = buf.len();
    buf.put_u32(0);
    buf.put_u8(2);
    buf.put_u8(FRAME_TYPE_SASL);
    buf.put_u16(0); // SASL frames ignore the channel field
    frame.encode(buf);
    let size = (buf.len() - size_pos) as u32;
    buf[size_pos..size_pos + 4].copy_from_slice(&size.to_be_bytes());
}

/// Encode an empty (heartbeat) frame on the given channel.
pub fn encode_empty_frame(buf: &mut BytesMut, channel: u16) {
    buf.put_u32(8); // size = header only
    buf.put_u8(2);
    buf.put_u8(FRAME_TYPE_AMQP);
    buf.put_u16(channel);
}

/// Maximum payload bytes that fit in one frame, given the negotiated
/// `max_frame_size` and the encoded performative size. Used by the sender to
/// split a large message into multi-frame transfers without re-encoding.
pub fn max_payload_for_frame(max_frame_size: usize, performative_size: usize) -> usize {
    max_frame_size.saturating_sub(FRAME_HEADER_LEN + performative_size)
}

fn proto_err(msg: impl Into<String>) -> ConnectError {
    ConnectError::msg(ErrorKind::ProtocolViolation, msg)
}

/// Try to decode a single frame from `src`, returning `Ok(None)` if more bytes
/// are needed. On success the consumed bytes are removed from `src`.
pub fn decode_frame(
    src: &mut BytesMut,
    max_frame_size: usize,
) -> Result<Option<Frame>, ConnectError> {
    if src.len() < FRAME_HEADER_LEN {
        return Ok(None);
    }
    let size = u32::from_be_bytes([src[0], src[1], src[2], src[3]]) as usize;
    if size < FRAME_HEADER_LEN {
        return Err(proto_err(format!("frame size {size} below header length")));
    }
    if size > max_frame_size {
        return Err(proto_err(format!(
            "frame size {size} exceeds max-frame-size {max_frame_size}"
        )));
    }
    if src.len() < size {
        return Ok(None); // incomplete
    }

    let mut frame = src.split_to(size).freeze();
    let _size = frame.get_u32();
    let doff = frame.get_u8();
    let ftype = frame.get_u8();
    let channel = frame.get_u16();

    let header_len = doff as usize * 4;
    if header_len < FRAME_HEADER_LEN || header_len > size {
        return Err(proto_err(format!("invalid data-offset {doff}")));
    }
    let extended = header_len - FRAME_HEADER_LEN;
    if frame.len() < extended {
        return Err(proto_err("truncated extended header"));
    }
    frame.advance(extended);

    let body = match ftype {
        FRAME_TYPE_AMQP => decode_amqp_body(frame)?,
        FRAME_TYPE_SASL => {
            let mut b = frame;
            FrameBody::Sasl(SaslFrame::decode(&mut b)?)
        }
        other => return Err(proto_err(format!("unknown frame type {other:#04x}"))),
    };
    Ok(Some(Frame { channel, body }))
}

fn decode_amqp_body(mut body: Bytes) -> Result<FrameBody, ConnectError> {
    if body.is_empty() {
        return Ok(FrameBody::Empty);
    }
    let performative = Performative::decode(&mut body)?;
    let payload = if body.is_empty() { None } else { Some(body) };
    Ok(FrameBody::Amqp(performative, payload))
}

/// Upper bound on the spare read capacity (re)established before each socket
/// read, so reads pull a large chunk per syscall instead of triggering
/// `BytesMut`'s small default growth as decoded frames are split off the front.
const READ_CHUNK: usize = 64 * 1024;
/// Lower bound on that spare capacity (also the floor for tiny `max-frame-size`).
const MIN_READ_CHUNK: usize = 4096;

/// A transfer body at least this large is written zero-copy via a gathered
/// (vectored) write instead of being copied into the write buffer — but only on
/// streams that report vectored-write support. Smaller bodies are inlined,
/// since the copy is cheaper than an extra scatter/gather segment.
const BODY_SEGMENT_THRESHOLD: usize = 4096;

/// Unwritten output above which senders stop queueing transfer frames (and
/// the client driver stops taking new commands) until the socket catches up.
/// Bounds per-connection send buffering and keeps every write pass short, so
/// the connection keeps reading while it writes (#57 follow-up: two peers
/// each writing a large burst without reading deadlocked).
pub const SEND_HIGH_WATER: usize = 4 << 20;

/// Once a throttled transport's unwritten output falls to this, it reports
/// [`IoEvent::Drained`] so the owner can resume the senders it held back.
pub const SEND_LOW_WATER: usize = 1 << 20;

/// A write buffer that grew past this for one burst (e.g. a large message on
/// a non-vectored stream) is released once written, rather than kept at its
/// high-water size for the connection's lifetime.
const WRITE_BUF_RETAIN: usize = 1 << 20;

/// The most segments handed to one gathered write.
const MAX_IOV: usize = 64;

/// What [`FramedTransport::next_event`] observed.
#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum IoEvent {
    /// A complete inbound frame.
    Frame(Frame),
    /// The transport was throttled ([`FramedTransport::note_send_throttled`])
    /// and its unwritten output has fallen to [`SEND_LOW_WATER`]: held-back
    /// senders may queue more.
    Drained,
}

/// A stream wrapper that reads/writes whole frames with buffered, batched IO.
///
/// Writes are resumable: queued output is written as far as the socket
/// accepts, and the rest stays queued (with a cursor) for the next poll. The
/// connection loops drive that through [`next_event`](Self::next_event),
/// which keeps reading inbound frames while output drains, so a peer that is
/// itself blocked writing to us can never deadlock the connection.
#[derive(Debug)]
pub struct FramedTransport<S> {
    stream: S,
    read_buf: BytesMut,
    write_buf: BytesMut,
    /// Large transfer bodies held out of `write_buf` for a gathered write, each
    /// paired with the offset in `write_buf` at which it belongs on the wire.
    out_bodies: Vec<(usize, Bytes)>,
    /// Total length of the bodies in `out_bodies`.
    bodies_len: usize,
    /// Wire bytes of the queued batch already written to the stream.
    written: usize,
    /// Bytes were written since the stream was last flushed.
    needs_flush: bool,
    /// A sender stopped queueing at [`SEND_HIGH_WATER`] and waits for
    /// [`IoEvent::Drained`].
    throttled: bool,
    /// Bytes queued since the last [`take_queued`](Self::take_queued).
    queued: usize,
    /// Whether the stream supports true vectored writes. When false, bodies
    /// are always inlined into `write_buf`.
    vectored: bool,
    /// The write buffer's initial capacity (restored after a large burst).
    write_cap: usize,
    max_frame_size: usize,
    last_read_size: usize,
}

impl<S: IoStream> FramedTransport<S> {
    /// Wrap `stream`, accepting frames up to `max_frame_size` bytes.
    pub fn new(stream: S, max_frame_size: u32) -> Self {
        let cap = (max_frame_size as usize).clamp(4096, 1 << 20);
        let vectored = stream.is_write_vectored();
        FramedTransport {
            stream,
            read_buf: BytesMut::with_capacity(cap),
            write_buf: BytesMut::with_capacity(cap),
            out_bodies: Vec::new(),
            bodies_len: 0,
            written: 0,
            needs_flush: false,
            throttled: false,
            queued: 0,
            vectored,
            write_cap: cap,
            max_frame_size: max_frame_size as usize,
            last_read_size: 0,
        }
    }

    /// The byte length of the most recently decoded frame (for metrics).
    pub fn last_read_size(&self) -> usize {
        self.last_read_size
    }

    /// Update the negotiated maximum frame size (after `open`).
    pub fn set_max_frame_size(&mut self, max_frame_size: u32) {
        self.max_frame_size = max_frame_size as usize;
    }

    /// Borrow the underlying stream (e.g. for the protocol-header handshake).
    pub fn stream_mut(&mut self) -> &mut S {
        &mut self.stream
    }

    /// Unwrap the underlying stream.
    pub fn into_inner(self) -> S {
        self.stream
    }

    /// Read and decode the next frame. Cancel-safe: partial reads accumulate in
    /// the internal buffer, so a cancelled call loses no data. Does not write;
    /// a connection loop uses [`next_event`](Self::next_event) instead.
    pub async fn read_frame(&mut self) -> Result<Frame, ConnectError> {
        std::future::poll_fn(|cx| self.poll_read_frame(cx)).await
    }

    /// Wait for the next inbound frame while writing queued output as the
    /// socket accepts it; or, when throttled, until output drains to
    /// [`SEND_LOW_WATER`]. Cancel-safe: written bytes are tracked and partial
    /// reads stay buffered.
    pub async fn next_event(&mut self) -> Result<IoEvent, ConnectError> {
        std::future::poll_fn(|cx| {
            if (self.pending_bytes() > 0 || self.needs_flush)
                && let Poll::Ready(Err(e)) = self.poll_write_queued(cx)
            {
                return Poll::Ready(Err(e));
            }
            if self.throttled && self.pending_bytes() <= SEND_LOW_WATER {
                self.throttled = false;
                return Poll::Ready(Ok(IoEvent::Drained));
            }
            self.poll_read_frame(cx).map(|r| r.map(IoEvent::Frame))
        })
        .await
    }

    fn poll_read_frame(&mut self, cx: &mut Context<'_>) -> Poll<Result<Frame, ConnectError>> {
        loop {
            let before = self.read_buf.len();
            if let Some(frame) = decode_frame(&mut self.read_buf, self.max_frame_size)? {
                self.last_read_size = before - self.read_buf.len();
                return Poll::Ready(Ok(frame));
            }
            // Re-establish a worthwhile chunk of spare capacity before reading so
            // the socket read pulls many bytes per syscall rather than repeatedly
            // growing the buffer in small increments. `reserve` is a no-op when
            // spare capacity already suffices, and reclaims space freed as decoded
            // frames are split off and dropped.
            self.read_buf
                .reserve(self.max_frame_size.clamp(MIN_READ_CHUNK, READ_CHUNK));
            // `read_buf` is cancel-safe: a pending read drops no data.
            let read = self.stream.read_buf(&mut self.read_buf);
            let n = ready!(std::pin::pin!(read).poll(cx))?;
            if n == 0 {
                return Poll::Ready(Err(if self.read_buf.is_empty() {
                    ConnectError::msg(ErrorKind::PeerClosed, "connection closed by peer")
                } else {
                    proto_err("connection closed mid-frame")
                }));
            }
        }
    }

    /// Queue an AMQP frame in the write buffer (does not flush).
    pub fn queue_amqp(
        &mut self,
        channel: u16,
        performative: &Performative,
        payload: Option<&[u8]>,
    ) {
        let before = self.write_buf.len();
        encode_amqp_frame(&mut self.write_buf, channel, performative, payload);
        self.queued += self.write_buf.len() - before;
    }

    /// Queue a transfer frame whose `body` is the message payload.
    ///
    /// On a vectored-capable stream a large body is held out of `write_buf` and
    /// written zero-copy (no body memcpy); otherwise — and for small bodies —
    /// it is inlined exactly as [`queue_amqp`](Self::queue_amqp) would.
    pub fn queue_transfer(&mut self, channel: u16, performative: &Performative, body: Bytes) {
        let before = self.write_buf.len();
        if self.vectored && body.len() >= BODY_SEGMENT_THRESHOLD {
            encode_amqp_header(&mut self.write_buf, channel, performative, body.len());
            // The body belongs on the wire right after this header/performative.
            self.bodies_len += body.len();
            self.queued += body.len();
            self.out_bodies.push((self.write_buf.len(), body));
        } else {
            encode_amqp_frame(&mut self.write_buf, channel, performative, Some(&body));
        }
        self.queued += self.write_buf.len() - before;
    }

    /// Queue a SASL frame in the write buffer.
    pub fn queue_sasl(&mut self, frame: &SaslFrame) {
        let before = self.write_buf.len();
        encode_sasl_frame(&mut self.write_buf, frame);
        self.queued += self.write_buf.len() - before;
    }

    /// Queue an empty heartbeat frame.
    pub fn queue_empty(&mut self, channel: u16) {
        encode_empty_frame(&mut self.write_buf, channel);
        self.queued += FRAME_HEADER_LEN;
    }

    /// Number of queued, not yet written bytes (inline buffer plus held bodies).
    #[inline]
    pub fn pending_bytes(&self) -> usize {
        self.write_buf.len() + self.bodies_len - self.written
    }

    /// Bytes queued since the previous call (for send metrics and the
    /// heartbeat's "we sent something" bookkeeping); resets the count.
    pub fn take_queued(&mut self) -> usize {
        std::mem::take(&mut self.queued)
    }

    /// Whether senders should stop queueing transfer frames for now.
    #[inline]
    pub fn send_backlogged(&self) -> bool {
        self.pending_bytes() >= SEND_HIGH_WATER
    }

    /// Record that a sender held work back at [`SEND_HIGH_WATER`]; the next
    /// [`next_event`](Self::next_event) reports [`IoEvent::Drained`] once the
    /// backlog is down to [`SEND_LOW_WATER`].
    pub fn note_send_throttled(&mut self) {
        self.throttled = true;
    }

    /// Write all queued frames and flush the stream.
    pub async fn flush(&mut self) -> Result<(), ConnectError> {
        std::future::poll_fn(|cx| self.poll_write_queued(cx)).await
    }

    /// Write queued output until it is all written and flushed (`Ready(Ok)`)
    /// or the stream would block (`Pending`, progress kept in `written`).
    fn poll_write_queued(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectError>> {
        loop {
            let total = self.write_buf.len() + self.bodies_len;
            if self.written < total {
                let n = if self.out_bodies.is_empty() {
                    ready!(
                        Pin::new(&mut self.stream).poll_write(cx, &self.write_buf[self.written..])
                    )?
                } else {
                    let mut iov = [IoSlice::new(&[]); MAX_IOV];
                    let used = gather(&self.write_buf, &self.out_bodies, self.written, &mut iov);
                    ready!(Pin::new(&mut self.stream).poll_write_vectored(cx, &iov[..used]))?
                };
                if n == 0 {
                    return Poll::Ready(Err(ConnectError::msg(
                        ErrorKind::PeerClosed,
                        "connection closed during write",
                    )));
                }
                self.written += n;
                self.needs_flush = true;
                continue;
            }
            if total > 0 {
                self.out_bodies.clear();
                self.bodies_len = 0;
                self.written = 0;
                if self.write_buf.capacity() > WRITE_BUF_RETAIN.max(self.write_cap) {
                    self.write_buf = BytesMut::with_capacity(self.write_cap);
                } else {
                    self.write_buf.clear();
                }
            }
            if self.needs_flush {
                ready!(Pin::new(&mut self.stream).poll_flush(cx))?;
                self.needs_flush = false;
            }
            return Poll::Ready(Ok(()));
        }
    }

    /// Convenience: queue one AMQP frame and flush immediately.
    pub async fn send_amqp(
        &mut self,
        channel: u16,
        performative: &Performative,
        payload: Option<&[u8]>,
    ) -> Result<(), ConnectError> {
        self.queue_amqp(channel, performative, payload);
        self.flush().await
    }

    /// Convenience: queue one SASL frame and flush immediately.
    pub async fn send_sasl(&mut self, frame: &SaslFrame) -> Result<(), ConnectError> {
        self.queue_sasl(frame);
        self.flush().await
    }
}

/// Fill `iov` with the unwritten part of the queued output in wire order —
/// the inline header/performative runs of `write_buf` interleaved with the
/// held bodies — skipping the first `skip` bytes. Returns the slices used.
fn gather<'a>(
    write_buf: &'a [u8],
    bodies: &'a [(usize, Bytes)],
    mut skip: usize,
    iov: &mut [IoSlice<'a>; MAX_IOV],
) -> usize {
    let mut used = 0;
    let mut push = |seg: &'a [u8]| -> bool {
        if seg.is_empty() {
            return true;
        }
        if skip >= seg.len() {
            skip -= seg.len();
            return true;
        }
        iov[used] = IoSlice::new(&seg[skip..]);
        skip = 0;
        used += 1;
        used < MAX_IOV
    };
    let mut pos = 0;
    for (off, body) in bodies {
        if !push(&write_buf[pos..*off]) || !push(&body[..]) {
            return used;
        }
        pos = *off;
    }
    push(&write_buf[pos..]);
    used
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::performatives::{Close, Open};

    #[test]
    fn amqp_frame_round_trip() {
        let mut buf = BytesMut::new();
        let perf = Performative::Open(Open::new("c1"));
        encode_amqp_frame(&mut buf, 0, &perf, None);
        // header size field equals the buffer length
        assert_eq!(
            u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize,
            buf.len()
        );

        let frame = decode_frame(&mut buf, 1 << 20).unwrap().unwrap();
        assert_eq!(frame.channel, 0);
        assert_eq!(frame.body, FrameBody::Amqp(perf, None));
        assert!(buf.is_empty());
    }

    #[test]
    fn transfer_payload_preserved() {
        use crate::types::performatives::Transfer;
        let mut buf = BytesMut::new();
        let perf = Performative::Transfer(Transfer {
            handle: 1,
            delivery_id: Some(7),
            ..Default::default()
        });
        let payload = b"the message body bytes";
        encode_amqp_frame(&mut buf, 3, &perf, Some(payload));
        let frame = decode_frame(&mut buf, 1 << 20).unwrap().unwrap();
        assert_eq!(frame.channel, 3);
        match frame.body {
            FrameBody::Amqp(p, Some(body)) => {
                assert_eq!(p, perf);
                assert_eq!(&body[..], payload);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn empty_frame_is_heartbeat() {
        let mut buf = BytesMut::new();
        encode_empty_frame(&mut buf, 0);
        assert_eq!(buf.len(), 8);
        let frame = decode_frame(&mut buf, 1 << 20).unwrap().unwrap();
        assert_eq!(frame.body, FrameBody::Empty);
    }

    #[test]
    fn partial_frame_returns_none() {
        let mut full = BytesMut::new();
        encode_amqp_frame(&mut full, 0, &Performative::Close(Close::default()), None);
        let mut partial = full.clone();
        partial.truncate(full.len() - 1);
        assert!(decode_frame(&mut partial, 1 << 20).unwrap().is_none());
        // and the whole thing decodes
        assert!(decode_frame(&mut full, 1 << 20).unwrap().is_some());
    }

    #[test]
    fn oversize_frame_rejected() {
        let mut buf = BytesMut::new();
        encode_amqp_frame(&mut buf, 0, &Performative::Open(Open::new("x")), None);
        assert!(decode_frame(&mut buf, 4).is_err());
    }

    #[test]
    fn malformed_frames_never_panic() {
        use crate::types::performatives::Transfer;
        // A valid frame, then every truncation and single-byte corruption of it,
        // must decode to Ok/Err — never panic (fault-injection robustness).
        let mut full = BytesMut::new();
        encode_amqp_frame(
            &mut full,
            0,
            &Performative::Transfer(Transfer {
                handle: 1,
                delivery_id: Some(1),
                delivery_tag: Some(bytes::Bytes::from_static(b"t")),
                ..Default::default()
            }),
            Some(b"a multi-byte payload"),
        );
        let full = full.freeze();

        for cut in 0..=full.len() {
            let mut buf = BytesMut::from(&full[..cut]);
            let _ = decode_frame(&mut buf, 1 << 20);
        }
        for i in 0..full.len() {
            let mut v = full.to_vec();
            v[i] ^= 0xff;
            let mut buf = BytesMut::from(&v[..]);
            let _ = decode_frame(&mut buf, 1 << 20);
        }
    }

    #[tokio::test]
    async fn framed_transport_over_duplex() {
        let (client, server) = tokio::io::duplex(4096);
        let mut ct = FramedTransport::new(client, 1 << 16);
        let mut st = FramedTransport::new(server, 1 << 16);

        let open = Performative::Open(Open::new("peer-a"));
        ct.send_amqp(0, &open, None).await.unwrap();

        let frame = st.read_frame().await.unwrap();
        assert_eq!(frame.body, FrameBody::Amqp(open, None));

        // batch two frames, flush once
        st.queue_amqp(0, &Performative::Close(Close::default()), None);
        st.queue_empty(0);
        assert!(st.pending_bytes() > 0);
        st.flush().await.unwrap();

        assert!(matches!(
            ct.read_frame().await.unwrap().body,
            FrameBody::Amqp(Performative::Close(_), None)
        ));
        assert_eq!(ct.read_frame().await.unwrap().body, FrameBody::Empty);
    }

    fn transfer(handle: u32) -> Performative {
        Performative::Transfer(crate::types::performatives::Transfer {
            handle,
            ..Default::default()
        })
    }

    /// Both ends queue more than the pipe holds, then each waits for the
    /// other's frames. Whole-burst flushes with reads suspended deadlocked
    /// here; `next_event` keeps reading while it writes.
    #[tokio::test]
    async fn peers_writing_large_bursts_both_ways_do_not_deadlock() {
        const FRAMES: usize = 128;
        let (a, b) = tokio::io::duplex(8 * 1024);
        let run = |io| async move {
            let mut t = FramedTransport::new(io, 1 << 16);
            for i in 0..FRAMES {
                t.queue_transfer(0, &transfer(i as u32), Bytes::from(vec![i as u8; 8 * 1024]));
            }
            let mut received = 0;
            while received < FRAMES {
                match t.next_event().await.unwrap() {
                    IoEvent::Frame(f) => match f.body {
                        FrameBody::Amqp(Performative::Transfer(tr), Some(body)) => {
                            assert_eq!(tr.handle as usize, received);
                            assert!(body.iter().all(|&x| x == received as u8));
                            received += 1;
                        }
                        other => panic!("unexpected {other:?}"),
                    },
                    IoEvent::Drained => {}
                }
            }
            t.flush().await.unwrap();
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(run(a), run(b));
        })
        .await
        .expect("both peers finish: neither blocks the other's writes");
    }

    #[tokio::test]
    async fn throttled_transport_reports_drained_at_low_water() {
        let (a, b) = tokio::io::duplex(64 * 1024);
        let mut t = FramedTransport::new(a, 1 << 20);
        let reader = tokio::spawn(async move {
            let mut r = FramedTransport::new(b, 1 << 20);
            let mut n = 0;
            while r.read_frame().await.is_ok() {
                n += 1;
            }
            n
        });
        for i in 0..80 {
            t.queue_transfer(0, &transfer(i), Bytes::from(vec![0u8; 64 * 1024]));
        }
        assert!(
            t.send_backlogged(),
            "5 MiB queued is over the high-water mark"
        );
        t.note_send_throttled();
        loop {
            if let IoEvent::Drained = t.next_event().await.unwrap() {
                break;
            }
        }
        assert!(t.pending_bytes() <= SEND_LOW_WATER);
        assert!(!t.send_backlogged());
        t.flush().await.unwrap();
        drop(t);
        assert_eq!(reader.await.unwrap(), 80);
    }

    #[tokio::test]
    async fn write_buffer_is_released_after_a_large_burst() {
        let (a, b) = tokio::io::duplex(1 << 20);
        let mut t = FramedTransport::new(a, 1 << 16);
        let reader = tokio::spawn(async move {
            let mut r = FramedTransport::new(b, 1 << 16);
            while r.read_frame().await.is_ok() {}
        });
        // Bodies under the gathered-write threshold are copied into write_buf.
        for i in 0..1024 {
            t.queue_transfer(0, &transfer(i), Bytes::from(vec![0u8; 2 * 1024]));
        }
        assert!(t.write_buf.capacity() > WRITE_BUF_RETAIN);
        t.flush().await.unwrap();
        assert!(t.write_buf.capacity() <= WRITE_BUF_RETAIN);
        assert_eq!(t.pending_bytes(), 0);
        drop(t);
        reader.await.unwrap();
    }

    #[test]
    fn gather_resumes_at_any_offset_in_wire_order() {
        let write_buf = b"hhhhIIIIjjjj";
        let bodies = vec![
            (4usize, Bytes::from_static(b"BODY-ONE")),
            (8usize, Bytes::from_static(b"body-two!")),
        ];
        let wire: Vec<u8> = [&b"hhhh"[..], b"BODY-ONE", b"IIII", b"body-two!", b"jjjj"].concat();
        for skip in 0..=wire.len() {
            let mut iov = [IoSlice::new(&[]); MAX_IOV];
            let used = gather(write_buf, &bodies, skip, &mut iov);
            let got: Vec<u8> = iov[..used].iter().flat_map(|s| s.iter().copied()).collect();
            assert_eq!(got, &wire[skip..], "skip {skip}");
        }
    }

    #[test]
    fn gather_stops_at_the_segment_limit() {
        let bodies: Vec<(usize, Bytes)> =
            (1..=100).map(|i| (i, Bytes::from_static(b"x"))).collect();
        let write_buf = vec![b'h'; 101];
        let mut iov = [IoSlice::new(&[]); MAX_IOV];
        assert_eq!(gather(&write_buf, &bodies, 0, &mut iov), MAX_IOV);
    }
}

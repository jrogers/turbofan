//! A session's egress ring: its latest responses, kept as the bytes a snapshot holds of them, in
//! chunks a snapshot shares rather than copies. Encoding them as one was taken held the node's
//! task up for 6 ms with 100 sessions of 8192 responses each, and 84 ms with 1,000.

use std::sync::Arc;

use super::*;

/// The most a chunk holds, unless one response is more: what's copied when a response is added to
/// a chunk a snapshot being written shares, and what's kept of a chunk whose first are gone.
const MAX_CHUNK_BYTES: usize = 16 << 10;

/// Responses in order, by `egress_seq`: the oldest are dropped for new ones.
#[derive(Debug, Default)]
pub(super) struct Ring {
    /// `EgressState` messages, each framed, whole in one chunk. None is empty.
    chunks: VecDeque<Arc<Vec<u8>>>,
    /// Where in the first chunk the oldest starts: those before it are dropped.
    start: usize,
    len: usize,
}

impl Ring {
    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn push_back(&mut self, egress_seq: u64, payload: &[u8]) {
        let message = wire::EgressState { egress_seq, payload };
        // With the room encoding makes for a frame, or the last in a chunk would double its room.
        let room = payload.len() + codec::SMALL_FRAME_BYTES;
        if self.chunks.back().is_none_or(|chunk| chunk.len() + room > MAX_CHUNK_BYTES) {
            self.chunks.push_back(Arc::default());
        }
        // Copied first if a snapshot being written has it.
        let chunk = Arc::make_mut(self.chunks.back_mut().expect("just pushed"));
        codec::encode_frame(&message, chunk).expect("payloads are within their limit");
        self.len += 1;
    }

    /// Drops the oldest, if there's one.
    pub(super) fn pop_front(&mut self) {
        let Some(chunk) = self.chunks.front() else { return };
        let len = chunk[self.start..].first_chunk().expect("a whole frame");
        self.start += 4 + usize::try_from(u32::from_le_bytes(*len)).expect("u32 fits usize");
        self.len -= 1;
        if self.start == chunk.len() {
            self.chunks.pop_front();
            self.start = 0;
        }
        debug_assert_eq!(self.len == 0, self.chunks.is_empty());
    }

    /// Those after `egress_seq`, each with its own.
    pub(super) fn after(&self, egress_seq: u64) -> Vec<(u64, Vec<u8>)> {
        let mut after = Vec::new();
        for (chunk, start) in self.chunks() {
            let mut rest = &chunk[start..];
            while let Some((message, len)) = codec::decode_frame(rest).expect("frames this node encoded") {
                let wire::Decoded::EgressState(e) = message else { unreachable!("only EgressStates are pushed") };
                if e.egress_seq() > egress_seq {
                    after.push((e.egress_seq(), e.payload().to_vec()));
                }
                rest = &rest[len..];
            }
        }
        after
    }

    /// Its chunks, and where each one's messages start: together, what a snapshot holds of it.
    pub(super) fn chunks(&self) -> impl Iterator<Item = (&Arc<Vec<u8>>, usize)> {
        self.chunks.iter().enumerate().map(|(i, chunk)| (chunk, if i == 0 { self.start } else { 0 }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A ring's chunks, as a snapshot holds them.
    type Shared = Vec<(Arc<Vec<u8>>, usize)>;

    /// A ring holds what a queue of the same responses does, as they're added and dropped, across
    /// chunks, of any size; and what a snapshot shares of it stays as it was.
    #[test]
    fn a_ring_is_a_queue_and_a_snapshot_of_it_is_frozen() {
        let (mut ring, mut model) = (Ring::default(), VecDeque::new());
        let bytes = |ring: &Ring| ring.chunks().flat_map(|(c, start)| c[start..].to_vec()).collect::<Vec<_>>();
        let mut frozen: Option<(Shared, Vec<u8>)> = None;
        for seq in 1..=3000_u64 {
            let len = [0, 8, 300, MAX_CHUNK_BYTES - 1, 40_000][usize::try_from(seq % 7 % 5).unwrap()];
            let payload = vec![seq.to_le_bytes()[0]; len];
            while ring.len() >= 50 {
                ring.pop_front();
                model.pop_front();
            }
            ring.push_back(seq, &payload);
            model.push_back((seq, payload));
            assert_eq!(ring.len(), model.len());
            if seq % 37 == 0 {
                assert_eq!(ring.after(0), Vec::from(model.clone()));
                assert_eq!(ring.after(seq - 5), Vec::from(model.clone()).split_off(model.len() - 5));
                if let Some((chunks, as_it_was)) = frozen.take() {
                    let now: Vec<u8> = chunks.iter().flat_map(|(c, start)| c[*start..].to_vec()).collect();
                    assert!(now == as_it_was, "changed after it was shared, by {seq}");
                }
                frozen = Some((ring.chunks().map(|(c, start)| (Arc::clone(c), start)).collect(), bytes(&ring)));
            }
        }
        while ring.len() > 0 {
            ring.pop_front();
        }
        assert!(bytes(&ring).is_empty());
        ring.pop_front();
        assert_eq!(ring.len(), 0, "none to drop");
    }

    /// A chunk is filled to its limit and no further: what's copied when a snapshot shares it.
    #[test]
    fn a_chunk_is_filled_to_its_limit() {
        for (over, chunks) in [(0, 1), (1, 2)] {
            let mut ring = Ring::default();
            ring.push_back(1, &[7; 100]);
            let used = ring.chunks[0].len();
            ring.push_back(2, &vec![7; MAX_CHUNK_BYTES - used - codec::SMALL_FRAME_BYTES + over]);
            assert_eq!(ring.chunks.len(), chunks, "{over} bytes over");
        }
    }
}

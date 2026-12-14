use bytes::{Buf, Bytes, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

use crate::common::error::{Result, TaibaiError};
use crate::protocol::message::{
    Message, MessageHeader, HEADER_SIZE, MSG_TYPE_BATCH_EXECUTE, MSG_TYPE_CLOSE_STMT,
    MSG_TYPE_EXECUTE, MSG_TYPE_NOTIFICATION, MSG_TYPE_NOTIFICATION_DELETE,
    MSG_TYPE_NOTIFICATION_INSERT, MSG_TYPE_NOTIFICATION_UPDATE, MSG_TYPE_PREPARE, MSG_TYPE_QUERY,
    MSG_TYPE_REPL_EVENT, MSG_TYPE_REPL_SEGMENT_CHUNK,
};

use crate::protocol::message::{MSG_TYPE_BULK_INSERT_COLUMNAR, MSG_TYPE_BULK_INSERT_COLUMNAR_TOKEN};

pub struct MessageCodec {
    max_message_size: usize,
    bulk_max_message_size: usize,
    compress_threshold: usize,
}

impl MessageCodec {
    pub fn with_bulk_max_message_size(mut self, bulk_max_message_size: usize) -> Self {
        self.bulk_max_message_size = bulk_max_message_size.max(self.max_message_size);
        self
    }

    pub fn new(max_message_size: usize) -> Self {
        Self {
            max_message_size,
            bulk_max_message_size: max_message_size,
            compress_threshold: 4096,
        }
    }

    pub fn with_compression(mut self, threshold: usize) -> Self {
        self.compress_threshold = threshold;
        self
    }
}

impl Decoder for MessageCodec {
    type Item = Message;
    type Error = TaibaiError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Message>> {
        if src.len() < HEADER_SIZE {
            return Ok(None);
        }

        let header_bytes: [u8; HEADER_SIZE] = src[..HEADER_SIZE].try_into().unwrap();
        let header = MessageHeader::decode(&header_bytes)?;

        let payload_len = header.payload_len as usize;
        // Bulk imports carry batch-proportional payloads and get their own
        // ceiling (see ServerSettings::max_bulk_message_size).
        let limit = if matches!(
            header.msg_type,
            MSG_TYPE_BULK_INSERT_COLUMNAR | MSG_TYPE_BULK_INSERT_COLUMNAR_TOKEN
        ) {
            self.bulk_max_message_size
        } else {
            self.max_message_size
        };
        if payload_len > limit {
            return Err(TaibaiError::Protocol(format!(
                "payload length {payload_len} exceeds max {limit}"
            )));
        }

        let total_len = HEADER_SIZE + payload_len;
        if src.len() < total_len {
            src.reserve(total_len - src.len());
            return Ok(None);
        }

        src.advance(HEADER_SIZE);
        let payload = if payload_len > 0 {
            let raw = src.split_to(payload_len);
            let is_prepared = matches!(
                header.msg_type,
                MSG_TYPE_PREPARE | MSG_TYPE_EXECUTE | MSG_TYPE_CLOSE_STMT | MSG_TYPE_BATCH_EXECUTE
            );
            // Bulk payloads start with length/table/token bytes, not a zlib
            // header; sniffing 0x78 there could corrupt a payload whose
            // first byte happens to match.
            let is_bulk = matches!(
                header.msg_type,
                MSG_TYPE_BULK_INSERT_COLUMNAR | MSG_TYPE_BULK_INSERT_COLUMNAR_TOKEN
            );
            if !is_prepared && !is_bulk && raw.len() >= 8 && raw[0] == 0x78 {
                match crate::protocol::compress::zlib_decompress_complete(&raw) {
                    Some(decompressed) => Bytes::from(decompressed),
                    None => raw.freeze(),
                }
            } else {
                raw.freeze()
            }
        } else {
            Bytes::new()
        };

        Ok(Some(Message {
            msg_type: header.msg_type,
            payload,
        }))
    }
}

impl Encoder<Message> for MessageCodec {
    type Error = TaibaiError;

    fn encode(&mut self, msg: Message, dst: &mut BytesMut) -> Result<()> {
        let is_bulk = msg.msg_type == 0x20
            || msg.msg_type == 0x21
            || msg.msg_type == 0x23
            || msg.msg_type == MSG_TYPE_BULK_INSERT_COLUMNAR_TOKEN;
        let is_query = msg.msg_type == MSG_TYPE_QUERY;
        let is_prepared = matches!(
            msg.msg_type,
            MSG_TYPE_PREPARE | MSG_TYPE_EXECUTE | MSG_TYPE_CLOSE_STMT | MSG_TYPE_BATCH_EXECUTE
        );
        // Notification payloads were compressed once by the pubsub fan-out
        // thread; compressing here again would force clients to decompress
        // twice and pay double CPU per subscriber. The delete/update event
        // types share the fan-out path, so they are exempt too.
        let is_pubsub_push = matches!(
            msg.msg_type,
            MSG_TYPE_NOTIFICATION
                | MSG_TYPE_NOTIFICATION_INSERT
                | MSG_TYPE_NOTIFICATION_DELETE
                | MSG_TYPE_NOTIFICATION_UPDATE
        );
        // Replication pushes carry pre-compressed WAL frames and raw
        // segment bytes: zlib on top would burn CPU for no size win.
        let is_replication_push = matches!(
            msg.msg_type,
            MSG_TYPE_REPL_EVENT | MSG_TYPE_REPL_SEGMENT_CHUNK
        );
        let should_compress = !is_bulk
            && !is_replication_push
            && !is_query
            && !is_prepared
            && !is_pubsub_push
            && msg.payload.len() > self.compress_threshold;

        let payload = if should_compress {
            match crate::protocol::compress::zlib_compress(&msg.payload) {
                Ok(compressed) => {
                    tracing::trace!(
                        original = msg.payload.len(),
                        compressed = compressed.len(),
                        "payload compressed"
                    );
                    Bytes::from(compressed)
                }
                Err(_) => msg.payload,
            }
        } else {
            msg.payload
        };

        let header = MessageHeader {
            msg_type: msg.msg_type,
            payload_len: payload.len() as u32,
        };

        let header_bytes = header.encode();
        dst.reserve(HEADER_SIZE + payload.len());
        dst.extend_from_slice(&header_bytes);
        dst.extend_from_slice(&payload);

        Ok(())
    }
}

#[cfg(test)]
#[path = "codec_test.rs"]
mod tests;

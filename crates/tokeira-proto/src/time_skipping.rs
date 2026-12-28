//! Wire compatibility for the time-skipping settings embedded in Temporal requests.

use prost::{
    DecodeError, Message,
    bytes::{Buf, BufMut},
    encoding::{self, DecodeContext, WireType},
};

use crate::common::FastForwardConfig;

/// Workflow time-skipping settings from `temporal/api/common/v1/message.proto:421-445`.
///
/// API v1.62.8–v1.62.11 can send a bool at tag 2. Both that layout and
/// v1.62.12–v1.62.14 allow a duration at tag 4. API v1.63.0–v1.63.4
/// uses tag 2 for a duration.
/// Its seconds and nanos are varints where v1.63.5–v1.64.6 expects the
/// length-delimited ID and duration of [`FastForwardConfig`]. Skipping
/// mismatches at both levels lets the frontend check presence as it does
/// with protobuf-go (v1.36.11 `internal/impl/decode.go:176-230`).
///
/// Like the other prost bindings, this drops unknown bytes. Every request
/// setting this message is refused, so no accepted request loses settings
/// (`service/frontend/workflow_handler.go:699-715,2364-2366,2414-2423,5828-5849,7096-7098 @ v1.32.0`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct TimeSkippingConfig {
    /// A false value still requests the feature when the message is present.
    pub enabled: bool,
    /// Repeated occurrences contribute to one fast-forward request.
    pub fast_forward_config: Option<FastForwardConfig>,
    /// Prevent child executions from inheriting the enabled flag.
    pub disable_propagation: bool,
    /// Skip limit across the runs of one session.
    pub max_session_skip_count: i32,
}

enum Config {
    TimeSkipping,
    FastForward,
}

impl Config {
    // Keep both sets of wire types together. A length-delimited tag 2
    // means different things at each level (common/v1/message.proto:421-464).
    fn mismatched(self, tag: u32, wire: WireType) -> bool {
        let expected = match (self, tag) {
            (Self::TimeSkipping, 1 | 3 | 4) => WireType::Varint,
            (Self::TimeSkipping, 2) | (Self::FastForward, 1 | 2) => WireType::LengthDelimited,
            _ => return false,
        };
        wire != expected
    }
}

// Borrow the existing message so repeated occurrences merge in place.
// Going through prost's message::merge keeps its length checks and charges
// this level against the caller's recursion budget (prost 0.14.3
// src/encoding.rs:139-164,797-818). Only the nested wire check differs.
struct FastForwardMerge<'a>(&'a mut FastForwardConfig);

impl Message for FastForwardMerge<'_> {
    fn merge_field(
        &mut self,
        tag: u32,
        wire: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        if Config::FastForward.mismatched(tag, wire) {
            return encoding::skip_field(wire, tag, buf, ctx);
        }
        self.0.merge_field(tag, wire, buf, ctx)
    }

    fn encode_raw(&self, buf: &mut impl BufMut) {
        self.0.encode_raw(buf);
    }

    fn encoded_len(&self) -> usize {
        self.0.encoded_len()
    }

    fn clear(&mut self) {
        self.0.clear();
    }
}

impl Message for TimeSkippingConfig {
    fn encode_raw(&self, buf: &mut impl BufMut) {
        if self.enabled {
            encoding::bool::encode(1, &self.enabled, buf);
        }
        if let Some(config) = &self.fast_forward_config {
            encoding::message::encode(2, config, buf);
        }
        if self.disable_propagation {
            encoding::bool::encode(3, &self.disable_propagation, buf);
        }
        if self.max_session_skip_count != 0 {
            encoding::int32::encode(4, &self.max_session_skip_count, buf);
        }
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        // Check the wire type before allocating a submessage. A legacy bool
        // must not create an empty fast-forward request or erase an earlier one.
        if Config::TimeSkipping.mismatched(tag, wire) {
            return encoding::skip_field(wire, tag, buf, ctx);
        }
        let (field, result) = match tag {
            1 => (
                "enabled",
                encoding::bool::merge(wire, &mut self.enabled, buf, ctx),
            ),
            2 => (
                "fast_forward_config",
                encoding::message::merge(
                    wire,
                    &mut FastForwardMerge(self.fast_forward_config.get_or_insert_default()),
                    buf,
                    ctx,
                ),
            ),
            3 => (
                "disable_propagation",
                encoding::bool::merge(wire, &mut self.disable_propagation, buf, ctx),
            ),
            4 => (
                "max_session_skip_count",
                encoding::int32::merge(wire, &mut self.max_session_skip_count, buf, ctx),
            ),
            _ => return encoding::skip_field(wire, tag, buf, ctx),
        };
        result.map_err(|mut error| {
            error.push("TimeSkippingConfig", field);
            error
        })
    }

    fn encoded_len(&self) -> usize {
        let mut len = 0;
        if self.enabled {
            len += encoding::bool::encoded_len(1, &self.enabled);
        }
        if let Some(config) = &self.fast_forward_config {
            len += encoding::message::encoded_len(2, config);
        }
        if self.disable_propagation {
            len += encoding::bool::encoded_len(3, &self.disable_propagation);
        }
        if self.max_session_skip_count != 0 {
            len += encoding::int32::encoded_len(4, &self.max_session_skip_count);
        }
        len
    }

    fn clear(&mut self) {
        *self = Self::default();
    }
}

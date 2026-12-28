//! Sizes used by Temporal's payload limits. Prost omits default map
//! fields. Go includes both fields, so every enclosing length prefix
//! must use the corrected size, even across a varint boundary.
//! Wire tags follow temporal/api/{common,failure,update}/v1/message.proto.

use crate::public::temporal::api::{
    common::v1 as common,
    failure::v1::{Failure, failure::FailureInfo},
    update::v1 as update,
};
use prost::{Message, encoding::message};

/// The size the Go protobuf runtime reports to Temporal's limit checks.
pub trait GoSize {
    /// Include map keys and values even when they equal their defaults.
    fn go_size(&self) -> usize;
}

/// The encoded length of a length-delimited field of `len` bytes.
pub fn length_delimited_size(tag: u32, len: usize) -> usize {
    prost::encoding::key_len(tag) + prost::encoding::encoded_len_varint(len as u64) + len
}

/// The encoded length of a string or bytes field of `len` bytes, which
/// proto3 leaves out when it is empty.
pub fn string_field_size(tag: u32, len: usize) -> usize {
    if len == 0 {
        0
    } else {
        length_delimited_size(tag, len)
    }
}

/// The length Go's encoding gives one entry of a map field numbered `tag`:
/// unlike prost, which leaves out an empty key or value, Go writes both
/// (`sizeMap`, `google.golang.org/protobuf/internal/impl/codec_map.go:92-112`
/// at the version v1.32.0 builds with, v1.36.11), so an entry with an empty
/// `Payload` or empty bytes as its value counts 2 bytes more.
pub fn go_map_entry_size(tag: u32, key_len: usize, value_len: usize) -> usize {
    length_delimited_size(
        tag,
        length_delimited_size(1, key_len) + length_delimited_size(2, value_len),
    )
}

impl GoSize for common::Payload {
    fn go_size(&self) -> usize {
        self.metadata
            .iter()
            .map(|(key, value)| go_map_entry_size(1, key.len(), value.len()))
            .sum::<usize>()
            + string_field_size(2, self.data.len())
            + prost::encoding::message::encoded_len_repeated(3, &self.external_payloads)
    }
}

/// The length of a `map<string, Payload>` held as field 1, as `Memo`,
/// `SearchAttributes` and `Header` hold theirs, as Go encodes it.
pub fn go_payload_map_size<'a>(
    map: impl IntoIterator<Item = (&'a String, &'a common::Payload)>,
) -> usize {
    map.into_iter()
        .map(|(key, value)| go_map_entry_size(1, key.len(), value.go_size()))
        .sum()
}

impl GoSize for common::Payloads {
    fn go_size(&self) -> usize {
        self.payloads
            .iter()
            .map(|payload| length_delimited_size(1, payload.go_size()))
            .sum()
    }
}

impl GoSize for common::Memo {
    fn go_size(&self) -> usize {
        go_payload_map_size(&self.fields)
    }
}

// Only payloads can contain maps in these four failure variants. Leave
// unrelated fields to prost, including optional durations and enum values.
fn info_size(
    tag: u32,
    info: &impl Message,
    field: u32,
    details: Option<&common::Payloads>,
) -> usize {
    let mut size = info.encoded_len();
    if let Some(details) = details {
        size -= message::encoded_len(field, details);
        size += length_delimited_size(field, details.go_size());
    }
    length_delimited_size(tag, size)
}

impl GoSize for Failure {
    fn go_size(&self) -> usize {
        // Count each cause once. Measuring the entire suffix with prost
        // at each level would make deep worker failures quadratic
        // (service/frontend/workflow_handler.go:1285-1302,1884-1900 @ v1.32.0).
        let info = match &self.failure_info {
            Some(FailureInfo::ApplicationFailureInfo(i)) => info_size(5, i, 3, i.details.as_ref()),
            Some(FailureInfo::TimeoutFailureInfo(i)) => {
                info_size(6, i, 2, i.last_heartbeat_details.as_ref())
            }
            Some(FailureInfo::CanceledFailureInfo(i)) => info_size(7, i, 1, i.details.as_ref()),
            Some(FailureInfo::ResetWorkflowFailureInfo(i)) => {
                info_size(10, i, 1, i.last_heartbeat_details.as_ref())
            }
            Some(other) => other.encoded_len(),
            None => 0,
        };
        string_field_size(1, self.message.len())
            + string_field_size(2, self.source.len())
            + string_field_size(3, self.stack_trace.len())
            + self
                .cause
                .as_ref()
                .map_or(0, |cause| length_delimited_size(4, cause.go_size()))
            + self
                .encoded_attributes
                .as_ref()
                .map_or(0, |payload| length_delimited_size(20, payload.go_size()))
            + info
    }
}

impl GoSize for update::Request {
    fn go_size(&self) -> usize {
        // The in-flight byte limit includes the complete request, including
        // headers on both the input and any Nexus callbacks
        // (service/history/workflow/update/registry.go:418-430 @ v1.32.0).
        let input = self.input.as_ref().map_or(0, |input| {
            let header = input.header.as_ref().map_or(0, |header| {
                length_delimited_size(1, go_payload_map_size(&header.fields))
            });
            let args = input
                .args
                .as_ref()
                .map_or(0, |args| length_delimited_size(3, args.go_size()));
            length_delimited_size(2, header + string_field_size(2, input.name.len()) + args)
        });
        let callbacks = self
            .completion_callbacks
            .iter()
            .map(|callback| {
                let size = match &callback.variant {
                    Some(common::callback::Variant::Nexus(nexus)) => {
                        let headers = nexus
                            .header
                            .iter()
                            .map(|(k, v)| go_map_entry_size(2, k.len(), v.len()))
                            .sum::<usize>();
                        length_delimited_size(2, string_field_size(1, nexus.url.len()) + headers)
                            + message::encoded_len_repeated(100, &callback.links)
                    }
                    _ => callback.encoded_len(),
                };
                length_delimited_size(4, size)
            })
            .sum::<usize>();
        self.meta
            .as_ref()
            .map_or(0, |meta| message::encoded_len(1, meta))
            + input
            + string_field_size(3, self.request_id.len())
            + callbacks
            + message::encoded_len_repeated(5, &self.links)
    }
}

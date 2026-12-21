// SPDX-License-Identifier: Apache-2.0

//! Bounded OSC 52 writes from a trusted, focused terminal stream.

use base64::{
    Engine,
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD},
};

const MAX_TEXT: usize = 1024 * 1024;
const MAX_ENCODED: usize = MAX_TEXT.div_ceil(3) * 4;
const PREFIX: &[u8] = b"\x1b]52;";

/// VTE truncates OSC parameters at 1024 bytes and also dispatches on cancellation.
/// Track only the exact wire form alongside VTE, and require its OSC dispatch
/// plus a complete BEL or ST before decoding. Never forward raw child escapes.
#[derive(Default)]
pub(super) struct ClipboardWrite {
    frame: Vec<u8>,
}

impl ClipboardWrite {
    pub fn reset(&mut self) {
        self.frame.clear();
    }

    pub fn advance(&mut self, byte: u8, osc52: bool) -> Option<String> {
        if byte == b'\x1b' {
            if osc52 && self.frame.starts_with(PREFIX) {
                self.frame.push(byte);
            } else {
                self.frame.clear();
                self.frame.push(byte);
            }
        } else if self.frame.len() < PREFIX.len() {
            if !self.frame.is_empty() && byte == PREFIX[self.frame.len()] {
                self.frame.push(byte);
            } else {
                self.frame.clear();
            }
        } else if self.frame.last() == Some(&b'\x1b') {
            self.frame.pop();
            return self.finish(byte == b'\\');
        } else if byte == b'\x07' {
            return self.finish(osc52);
        } else if self.frame.len() < PREFIX.len() + 2 + MAX_ENCODED
            && (byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'=' | b';'))
        {
            self.frame.push(byte);
        } else {
            self.reset();
        }
        None
    }

    fn finish(&mut self, terminated: bool) -> Option<String> {
        let frame = std::mem::take(&mut self.frame);
        if !terminated {
            return None;
        }
        let body = &frame[PREFIX.len()..];
        let data = body
            .strip_prefix(b"c;")
            .or_else(|| body.strip_prefix(b";"))?;
        if data.is_empty() || data.len() > MAX_ENCODED {
            return None;
        }
        let engine = if data.len().is_multiple_of(4) {
            STANDARD
        } else {
            STANDARD_NO_PAD
        };
        let bytes = engine.decode(data).ok()?;
        if bytes.len() > MAX_TEXT {
            return None;
        }
        String::from_utf8(bytes).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::group::renderer::Renderer;
    use undercurrent_protocol::TerminalSizeDto;

    fn renderer() -> Renderer {
        Renderer::new(TerminalSizeDto {
            rows: 3,
            columns: 40,
        })
    }

    const WRITE: &[u8] = b"\x1b]52;c;aGVsbG8=\x07";

    #[test]
    fn writes_require_opt_in_and_are_separate_from_local_selection() {
        let mut view = renderer();
        let mut output = vec![];
        assert!(view.process_live(WRITE, &mut output).unwrap().is_empty());
        assert!(output.is_empty());
        view.toggle_clipboard_write();
        for byte in b"\x1b]52;;aGVsbG8\x1b" {
            assert!(view.process_live(&[*byte], &mut output).unwrap().is_empty());
            assert!(output.is_empty());
        }
        view.process_live(b"\\", &mut output).unwrap();
        assert_eq!(output, WRITE);
        assert!(view.take_copy().is_none());
        view.toggle_clipboard_write();
        view.process_live(WRITE, &mut output).unwrap();
        assert_eq!(output, WRITE);
    }

    #[test]
    fn ignores_queries_wrong_targets_clears_and_malformed_or_cancelled_writes() {
        let mut view = renderer().with_clipboard_write(true);
        let mut output = vec![];
        for input in [
            &b"\x1b]52;c;?\x07"[..],
            b"\x1b]52;;?\x1b\\",
            b"\x1b]52;p;aGVsbG8=\x07",
            b"\x1b]52;cp;aGVsbG8=\x07",
            b"\x1b]52;c;\x07",
            b"\x1b]52;c;/w==\x07",
            b"\x1b]52;c;not-base64\x07",
            b"\x1b]52;c;aGVs\rsbG8=\x07",
            b"\x1b]52;c;aGVsbG8=;extra\x07",
            b"\x1b]52;c;aGVsbG8=\x18",
            b"\x1b]52;c;aGVsbG8=\x1a",
            b"\x1b]52;c;aGVsbG8=\x1b[2J",
            b"\x1b]0;title\x07",
        ] {
            assert!(view.process_live(input, &mut output).unwrap().is_empty());
            assert!(output.is_empty(), "{input:?}");
        }
        view.process_live(WRITE, &mut output).unwrap();
        assert_eq!(output, WRITE);
    }

    #[test]
    fn checkpoints_background_and_copy_mode_cannot_complete_a_partial_write() {
        let mut view = renderer().with_clipboard_write(true);
        let mut output = vec![];
        let (before, after) = WRITE.split_at(9);
        view.process_live(before, &mut output).unwrap();
        view.reset(WRITE, false);
        view.process_live(after, &mut output).unwrap();
        view.process_live(before, &mut output).unwrap();
        view.process(b"");
        view.process_live(after, &mut output).unwrap();
        view.process_live(before, &mut output).unwrap();
        view.toggle_clipboard_write();
        view.toggle_clipboard_write();
        view.process_live(after, &mut output).unwrap();
        view.enter_copy();
        view.process_live(WRITE, &mut output).unwrap();
        assert!(output.is_empty());
    }

    #[test]
    fn handles_large_utf8_across_chunks_and_rejects_oversize_without_truncation() {
        let mut view = renderer().with_clipboard_write(true);
        let mut output = vec![];
        for extra in [1, 4, 0] {
            let text = "🍏".repeat(MAX_TEXT / 4) + &"x".repeat(extra);
            let frame = format!("\x1b]52;c;{}\x07", STANDARD.encode(text));
            for chunk in frame.as_bytes().chunks(16384) {
                assert!(view.process_live(chunk, &mut output).unwrap().is_empty());
            }
            if extra == 0 {
                assert_eq!(output.len(), frame.len());
                assert!(output == frame.as_bytes());
            } else {
                assert!(output.is_empty());
            }
        }
    }
}

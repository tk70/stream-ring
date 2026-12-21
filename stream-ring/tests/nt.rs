#![allow(missing_docs)]

// The `nt` primitives, through their public functions, so the same tests run on every target.

use core::ptr;

use stream_ring::nt::*;

#[repr(align(128))]
struct Lines([u8; 4 * 64]);

impl Lines {
    // Never 0, the untouched value.
    fn numbered() -> Self {
        let mut lines = Self([0; 4 * 64]);
        for (i, byte) in lines.0.iter_mut().enumerate() {
            *byte = (i % 255 + 1) as u8;
        }
        lines
    }

    // Whether the bytes outside `at..at + len` are all untouched.
    fn untouched_around(&self, at: usize, len: usize) -> bool {
        let (before, rest) = self.0.split_at(at);
        before.iter().chain(&rest[len..]).all(|&b| b == 0)
    }
}

// From every offset in a line to destinations at a few alignments, every length up to two lines
// and a bit: exactly the bytes asked for land, and nothing around them.
#[test]
fn load_bytes_copies_exactly() {
    let src = Lines::numbered();
    for offset in 0..64 {
        for dst_offset in [0, 1, 7, 32] {
            for len in 0..=2 * 64 + 1 {
                let mut dst = Lines([0; 4 * 64]);
                let (from, to) = (&src.0[offset..][..len], &mut dst.0[dst_offset..][..len]);
                unsafe { load_bytes(to.as_mut_ptr(), from.as_ptr(), len) };
                let at = format!("offset {offset}, to {dst_offset}, len {len}");
                assert_eq!(dst.0[dst_offset..][..len], src.0[offset..][..len], "{at}");
                assert!(dst.untouched_around(dst_offset, len), "{at}");
            }
        }
    }
}

// To destinations at a few alignments: exactly the line lands, and nothing around it.
#[test]
fn line_copies_copy_one_line() {
    let src = Lines::numbered();
    type Copy = unsafe fn(*mut u8, *const u8);
    for (name, copy) in [
        ("copy_line", copy_line as Copy),
        ("load_line_nt", load_line_nt),
    ] {
        for dst_offset in [0, 1, 7, 32, 64] {
            let mut dst = Lines([0; 4 * 64]);
            unsafe { copy(dst.0.as_mut_ptr().add(dst_offset), src.0.as_ptr().add(64)) };
            let at = format!("{name}, to {dst_offset}");
            assert_eq!(dst.0[dst_offset..][..64], src.0[64..][..64], "{at}");
            assert!(dst.untouched_around(dst_offset, 64), "{at}");
        }
    }
}

// From sources at a few alignments: exactly the line lands, and nothing around it.
#[test]
fn store_line_stores_one_line() {
    let src = Lines::numbered();
    for src_offset in [0, 1, 32, 128] {
        let mut dst = Lines([0; 4 * 64]);
        unsafe { store_line(dst.0.as_mut_ptr().add(128), src.0.as_ptr().add(src_offset)) };
        fence();
        assert_eq!(
            dst.0[128..][..128],
            src.0[src_offset..][..128],
            "from {src_offset}"
        );
        assert!(dst.untouched_around(128, 128), "from {src_offset}");
    }
}

// From sources at a few alignments, to every 32-byte boundary in two lines: exactly the 32 bytes
// land, and nothing around them.
#[test]
fn store_32_stores_32_bytes() {
    let src = Lines::numbered();
    for src_offset in [0, 1, 16, 32, 63] {
        for dst_offset in (0..=2 * 128).step_by(STORE_32_BYTES).take(8) {
            let mut dst = Lines([0; 4 * 64]);
            unsafe {
                store_32(
                    dst.0.as_mut_ptr().add(dst_offset),
                    src.0.as_ptr().add(src_offset),
                )
            };
            fence();
            let at = format!("from {src_offset}, to {dst_offset}");
            assert_eq!(dst.0[dst_offset..][..32], src.0[src_offset..][..32], "{at}");
            assert!(dst.untouched_around(dst_offset, 32), "{at}");
        }
    }
}

// A run of 32-byte stores from an offset inside a line, as a copy into a mapped buffer makes:
// every byte of the run lands, in order.
#[test]
fn store_32_runs_copy_across_lines() {
    let src = Lines::numbered();
    let mut dst = Lines([0; 4 * 64]);
    let (at, len) = (32, 6 * STORE_32_BYTES);
    for k in (0..len).step_by(STORE_32_BYTES) {
        unsafe { store_32(dst.0.as_mut_ptr().add(at + k), src.0.as_ptr().add(k)) };
    }
    fence();
    assert_eq!(dst.0[at..][..len], src.0[..len]);
    assert!(dst.untouched_around(at, len));
}

// Flushing lines just written, from anywhere in them, loses nothing.
#[test]
fn flush_line_keeps_data() {
    if !can_flush() {
        return;
    }
    let mut lines = Lines([0; 4 * 64]);
    lines.0.copy_from_slice(&Lines::numbered().0);
    for at in [0, 64 + 1, 2 * 64 + 32, 3 * 64 + 63] {
        unsafe { flush_line(lines.0.as_ptr().add(at)) };
    }
    assert_eq!(lines.0, Lines::numbered().0);
}

// Any address, even one nothing is mapped at.
#[test]
fn prefetch_nt_takes_any_address() {
    prefetch_nt(Lines::numbered().0.as_ptr());
    prefetch_nt(ptr::null());
    prefetch_nt(ptr::without_provenance(usize::MAX));
}

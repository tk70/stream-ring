pub(crate) const LINE_BYTES: u64 = 128;

pub(crate) use imp::{fence, store_line};

#[cfg(all(target_arch = "aarch64", not(miri)))]
mod imp {
    use core::arch::asm;

    /// # Safety
    /// `src` is valid for reads and `dst` for writes of `LINE_BYTES` bytes, `dst` is aligned to 16.
    #[inline(always)]
    pub(crate) unsafe fn store_line(dst: *mut u8, src: *const u8) {
        unsafe {
            asm!(
                "ldp q0, q1, [{src}]",
                "ldp q2, q3, [{src}, #32]",
                "stnp q0, q1, [{dst}]",
                "stnp q2, q3, [{dst}, #32]",
                "ldp q0, q1, [{src}, #64]",
                "ldp q2, q3, [{src}, #96]",
                "stnp q0, q1, [{dst}, #64]",
                "stnp q2, q3, [{dst}, #96]",
                src = in(reg) src,
                dst = in(reg) dst,
                out("v0") _,
                out("v1") _,
                out("v2") _,
                out("v3") _,
                options(nostack, preserves_flags),
            );
        }
    }

    #[inline(always)]
    pub(crate) fn fence() {
        unsafe { asm!("dmb ishst", options(nostack, preserves_flags)) };
    }
}

#[cfg(all(target_arch = "x86_64", not(miri)))]
mod imp {
    use core::arch::asm;

    /// # Safety
    /// `src` is valid for reads and `dst` for writes of `LINE_BYTES` bytes, `dst` is aligned to 16.
    #[inline(always)]
    pub(crate) unsafe fn store_line(dst: *mut u8, src: *const u8) {
        unsafe {
            asm!(
                "movdqu xmm0, [{src}]",
                "movdqu xmm1, [{src} + 16]",
                "movdqu xmm2, [{src} + 32]",
                "movdqu xmm3, [{src} + 48]",
                "movntdq [{dst}], xmm0",
                "movntdq [{dst} + 16], xmm1",
                "movntdq [{dst} + 32], xmm2",
                "movntdq [{dst} + 48], xmm3",
                "movdqu xmm0, [{src} + 64]",
                "movdqu xmm1, [{src} + 80]",
                "movdqu xmm2, [{src} + 96]",
                "movdqu xmm3, [{src} + 112]",
                "movntdq [{dst} + 64], xmm0",
                "movntdq [{dst} + 80], xmm1",
                "movntdq [{dst} + 96], xmm2",
                "movntdq [{dst} + 112], xmm3",
                src = in(reg) src,
                dst = in(reg) dst,
                out("xmm0") _,
                out("xmm1") _,
                out("xmm2") _,
                out("xmm3") _,
                options(nostack, preserves_flags),
            );
        }
    }

    #[inline(always)]
    pub(crate) fn fence() {
        unsafe { asm!("sfence", options(nostack, preserves_flags)) };
    }
}

// Plain stores: the Release store that publishes them needs no extra fence.
#[cfg(any(miri, not(any(target_arch = "aarch64", target_arch = "x86_64"))))]
mod imp {
    /// # Safety
    /// `src` is valid for reads and `dst` for writes of `LINE_BYTES` bytes, and they don't overlap.
    #[inline(always)]
    pub(crate) unsafe fn store_line(dst: *mut u8, src: *const u8) {
        unsafe { core::ptr::copy_nonoverlapping(src, dst, super::LINE_BYTES as usize) };
    }

    #[inline(always)]
    pub(crate) fn fence() {}
}

// Where the benchmark threads run.
//
// Linux: each thread is pinned to a CPU of its own, taken in order from the CPUs the process may run
// on, one per physical core while the mask has enough cores, SMT siblings after that. So `taskset`
// places the threads: `taskset -c 2,4` puts them on CPUs 2 and 4, `taskset -c 2,3` on the two
// siblings of one core. Without `taskset` it's the first CPUs on separate physical cores.
//
// Windows: the same, from the process affinity mask, which `start /affinity 14` sets in cmd (hex:
// CPUs 2 and 4), within one processor group of up to 64 CPUs. Pinned threads also run at priority
// 15, the highest short of the realtime class, and out of power throttling (EcoQoS).
//
// macOS has no thread affinity. User-interactive QoS keeps a thread on the performance cores while
// they are free.
//
// Elsewhere threads run where the scheduler puts them.

use std::fmt;

#[derive(Clone, Copy)]
pub struct Cpu {
    #[cfg(any(target_os = "linux", windows))]
    index: usize,
}

// A CPU for each of `N` threads.
pub fn choose<const N: usize>() -> [Cpu; N] {
    imp::choose()
}

impl Cpu {
    // Runs the calling thread on this CPU from now on.
    pub fn pin(self) {
        imp::pin(self);
    }
}

// The first `N` of `cpus`, the first of each physical core moved ahead of the others. `core` names
// the core of a CPU.
#[cfg(any(target_os = "linux", windows))]
fn spread<const N: usize, C: PartialEq>(cpus: Vec<usize>, core: impl Fn(usize) -> C) -> [Cpu; N] {
    let cores: Vec<C> = cpus.iter().map(|&cpu| core(cpu)).collect();
    let mut order: Vec<usize> = (0..cpus.len()).collect();
    order.sort_by_key(|&i| cores[..i].contains(&cores[i])); // stable
    let chosen = Vec::from_iter(order.iter().take(N).map(|&i| Cpu { index: cpus[i] }));
    chosen.try_into().unwrap_or_else(|_| {
        panic!("{N} threads need {N} CPUs, the process may run on CPUs {cpus:?}")
    })
}

#[cfg(any(target_os = "linux", windows))]
impl fmt::Display for Cpu {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CPU {}", self.index)
    }
}

#[cfg(target_os = "linux")]
mod imp {
    use super::Cpu;
    use std::{fs, io, mem};

    pub fn choose<const N: usize>() -> [Cpu; N] {
        // CPUs the calling thread may run on: the whole process's before any thread is pinned.
        let mut set: libc::cpu_set_t = unsafe { mem::zeroed() };
        let result = unsafe { libc::sched_getaffinity(0, size_of_val(&set), &mut set) };
        assert_eq!(result, 0, "{}", io::Error::last_os_error());
        let allowed = (0..libc::CPU_SETSIZE as usize)
            .filter(|&cpu| unsafe { libc::CPU_ISSET(cpu, &set) })
            .collect();
        // A core is named by the list of its CPUs, or by the CPU alone if that can't be read.
        super::spread(allowed, |cpu| {
            let path = format!("/sys/devices/system/cpu/cpu{cpu}/topology/core_cpus_list");
            fs::read_to_string(path).map_err(|_| cpu)
        })
    }

    pub fn pin(cpu: Cpu) {
        let mut set: libc::cpu_set_t = unsafe { mem::zeroed() };
        unsafe { libc::CPU_SET(cpu.index, &mut set) };
        let result = unsafe { libc::sched_setaffinity(0, size_of_val(&set), &set) };
        let error = io::Error::last_os_error();
        assert_eq!(result, 0, "pinning to CPU {}: {error}", cpu.index);
        // The thread moved before the call returned.
        assert_eq!(unsafe { libc::sched_getcpu() }, cpu.index as i32);
    }
}

#[cfg(target_os = "macos")]
mod imp {
    use super::{Cpu, fmt};

    pub fn choose<const N: usize>() -> [Cpu; N] {
        [Cpu {}; N]
    }

    pub fn pin(_: Cpu) {
        unsafe extern "C" {
            fn pthread_set_qos_class_self_np(qos_class: u32, relative_priority: i32) -> i32;
        }
        const QOS_CLASS_USER_INTERACTIVE: u32 = 0x21;
        let result = unsafe { pthread_set_qos_class_self_np(QOS_CLASS_USER_INTERACTIVE, 0) };
        assert_eq!(result, 0);
    }

    impl fmt::Display for Cpu {
        fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "performance cores (QoS)")
        }
    }
}

#[cfg(windows)]
mod imp {
    use super::Cpu;
    use std::{io, ptr};
    use windows_sys::Win32::System::SystemInformation::{
        GetLogicalProcessorInformation, RelationProcessorCore,
        SYSTEM_LOGICAL_PROCESSOR_INFORMATION as Info,
    };
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, GetCurrentProcessorNumber, GetCurrentThread, GetProcessAffinityMask,
        SetThreadAffinityMask, SetThreadInformation, SetThreadPriority,
        THREAD_POWER_THROTTLING_CURRENT_VERSION, THREAD_POWER_THROTTLING_EXECUTION_SPEED,
        THREAD_POWER_THROTTLING_STATE, THREAD_PRIORITY_TIME_CRITICAL, ThreadPowerThrottling,
    };

    pub fn choose<const N: usize>() -> [Cpu; N] {
        let (mut mask, mut system) = (0, 0);
        let result = unsafe { GetProcessAffinityMask(GetCurrentProcess(), &mut mask, &mut system) };
        check(result != 0, "reading the affinity mask");
        let allowed = (0..usize::BITS as usize)
            .filter(|cpu| mask >> cpu & 1 != 0)
            .collect();

        let mut length = 0;
        // Fails, giving the length it needs.
        unsafe { GetLogicalProcessorInformation(ptr::null_mut(), &mut length) };
        let mut info = vec![Info::default(); length as usize / size_of::<Info>()];
        let result = unsafe { GetLogicalProcessorInformation(info.as_mut_ptr(), &mut length) };
        check(result != 0, "reading the cores");
        info.retain(|info| info.Relationship == RelationProcessorCore);
        let core = |cpu: usize| info.iter().position(|c| c.ProcessorMask >> cpu & 1 != 0);
        super::spread(allowed, core)
    }

    pub fn pin(cpu: Cpu) {
        let thread = unsafe { GetCurrentThread() };
        // Base priority 15 in any class but realtime, which needs elevation.
        let result = unsafe { SetThreadPriority(thread, THREAD_PRIORITY_TIME_CRITICAL) };
        check(result != 0, "raising priority");
        let unthrottled = THREAD_POWER_THROTTLING_STATE {
            Version: THREAD_POWER_THROTTLING_CURRENT_VERSION,
            ControlMask: THREAD_POWER_THROTTLING_EXECUTION_SPEED,
            StateMask: 0,
        };
        let state = (&raw const unthrottled).cast();
        let size = size_of_val(&unthrottled) as u32;
        let result = unsafe { SetThreadInformation(thread, ThreadPowerThrottling, state, size) };
        check(result != 0, "opting out of power throttling");
        let result = unsafe { SetThreadAffinityMask(thread, 1 << cpu.index) };
        check(result != 0, "pinning");
        // The thread moved before the call returned.
        assert_eq!(unsafe { GetCurrentProcessorNumber() } as usize, cpu.index);
    }

    // Panics with the error of the call just made unless it succeeded.
    fn check(succeeded: bool, doing: &str) {
        assert!(succeeded, "{doing}: {}", io::Error::last_os_error());
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
mod imp {
    use super::{Cpu, fmt};

    pub fn choose<const N: usize>() -> [Cpu; N] {
        [Cpu {}; N]
    }

    pub fn pin(_: Cpu) {}

    impl fmt::Display for Cpu {
        fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "any CPU")
        }
    }
}

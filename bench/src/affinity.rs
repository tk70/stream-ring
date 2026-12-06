// Where the benchmark threads run.
//
// Linux: each thread is pinned to a CPU of its own, taken in order from the CPUs the process may run
// on, one per physical core while the mask has enough cores, SMT siblings after that. So `taskset`
// places the threads: `taskset -c 2,4` puts them on CPUs 2 and 4, `taskset -c 2,3` on the two
// siblings of one core. Without `taskset` it's the first CPUs on separate physical cores.
//
// macOS has no thread affinity. User-interactive QoS keeps a thread on the performance cores while
// they are free.
//
// Elsewhere threads run where the scheduler puts them.

use std::fmt;

#[derive(Clone, Copy)]
pub struct Cpu {
    #[cfg(target_os = "linux")]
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

#[cfg(target_os = "linux")]
mod imp {
    use super::{Cpu, fmt};
    use std::{fs, io, mem};

    pub fn choose<const N: usize>() -> [Cpu; N] {
        let allowed = allowed();
        let mut chosen = Vec::with_capacity(N);
        for &cpu in &allowed {
            if chosen.len() < N && !chosen.iter().any(|&c| core(c).contains(&cpu)) {
                chosen.push(cpu);
            }
        }
        for &cpu in &allowed {
            if chosen.len() < N && !chosen.contains(&cpu) {
                chosen.push(cpu);
            }
        }
        let chosen: [usize; N] = chosen.try_into().unwrap_or_else(|_| {
            panic!("{N} threads need {N} CPUs, the process may run on CPUs {allowed:?}")
        });
        chosen.map(|index| Cpu { index })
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

    // CPUs the calling thread may run on: the whole process's before any thread is pinned.
    fn allowed() -> Vec<usize> {
        let mut set: libc::cpu_set_t = unsafe { mem::zeroed() };
        let result = unsafe { libc::sched_getaffinity(0, size_of_val(&set), &mut set) };
        assert_eq!(result, 0, "{}", io::Error::last_os_error());
        (0..libc::CPU_SETSIZE as usize)
            .filter(|&cpu| unsafe { libc::CPU_ISSET(cpu, &set) })
            .collect()
    }

    // CPUs on the physical core of `cpu`, itself included.
    fn core(cpu: usize) -> Vec<usize> {
        let path = format!("/sys/devices/system/cpu/cpu{cpu}/topology/core_cpus_list");
        match fs::read_to_string(path) {
            Ok(list) => parse_list(list.trim()),
            Err(_) => vec![cpu],
        }
    }

    // "0-1,4" is [0, 1, 4].
    fn parse_list(list: &str) -> Vec<usize> {
        list.split(',')
            .flat_map(|range| {
                let (first, last) = range.split_once('-').unwrap_or((range, range));
                first.parse::<usize>().unwrap()..=last.parse::<usize>().unwrap()
            })
            .collect()
    }

    impl fmt::Display for Cpu {
        fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "CPU {}", self.index)
        }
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

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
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

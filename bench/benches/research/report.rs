// The results, as a table for each working set: a row for each way to load, a column for each way
// to store, and in each cell the medians of their runs, a line for each metric and a column for
// each r.

use std::io::{self, IsTerminal};

use comfy_table::Table;
use comfy_table::presets::UTF8_FULL;
use crossterm::style::{Stylize, style};

/// What each run measures, in ms.
pub const METRICS: [&str; 3] = ["WS reads", "producer", "consumer"];

/// Every round's ms of each metric, for one working set, r, store and load.
pub struct Run {
    pub mib: usize,
    pub r: f64,
    pub blocks: usize, // the working set is read in
    pub store: &'static str,
    pub load: &'static str,
    pub ms: [Vec<f64>; METRICS.len()],
}

impl Run {
    // The median of `metric`, in tenths of a ms: what a cell shows.
    fn tenths(&self, metric: usize) -> u64 {
        let mut ms = self.ms[metric].clone();
        ms.sort_by(f64::total_cmp);
        (ms[ms.len() / 2] * 10.0).round() as u64
    }
}

/// Prints what a cell holds, then the tables.
pub fn print(runs: &[Run]) {
    let mark = Mark::for_stdout();
    let rs = distinct(runs.iter().map(|run| run.r));
    let rs_text = rs.iter().map(f64::to_string).collect::<Vec<_>>().join(", ");
    println!("A table for each working set: a row for each way to load, a column for each way to");
    println!("store. Each cell holds ms, medians of the rounds:");
    for metric in METRICS {
        println!("  {metric:<8}  at r = {rs_text}");
    }
    println!(
        "{} marks the lowest of the table in its place.",
        mark.name()
    );
    for mib in distinct(runs.iter().map(|run| run.mib)) {
        let runs: Vec<&Run> = runs.iter().filter(|run| run.mib == mib).collect();
        println!();
        print_table(mib, &runs, &rs, mark);
    }
}

// The table of the runs of one working set.
fn print_table(mib: usize, runs: &[&Run], rs: &[f64], mark: Mark) {
    let loads = distinct(runs.iter().map(|run| run.load));
    let stores = distinct(runs.iter().map(|run| run.store));
    let find = |load, store, r| {
        let same = |run: &&&Run| run.load == load && run.store == store && run.r == r;
        runs.iter().find(same)
    };
    let blocks = rs.iter().map(|&r| {
        let run = runs.iter().find(|run| run.r == r);
        run.map_or("-".to_string(), |run| run.blocks.to_string())
    });
    let blocks = blocks.collect::<Vec<_>>().join(", ");
    println!("{mib} MiB working set, read in {blocks} blocks");

    // The lowest of each metric at each r.
    let best: Vec<Vec<Option<u64>>> = (0..METRICS.len())
        .map(|metric| {
            let at_r = |r: f64| runs.iter().filter(move |run| run.r == r);
            let lowest = |r: f64| at_r(r).map(|run| run.tenths(metric)).min();
            rs.iter().map(|&r| lowest(r)).collect()
        })
        .collect();
    let show = |tenths: u64| format!("{}.{}", tenths / 10, tenths % 10);
    let width = runs
        .iter()
        .flat_map(|run| (0..METRICS.len()).map(|metric| run.tenths(metric)));
    let width = width.map(|tenths| show(tenths).len()).max().unwrap_or(1);
    // A line for each metric, a number for each r.
    let cell = |load, store| {
        let line = |metric: usize| {
            let numbers = rs.iter().zip(&best[metric]).map(|(&r, &best)| {
                match find(load, store, r).map(|run| run.tenths(metric)) {
                    Some(tenths) => mark.apply(&show(tenths), width, Some(tenths) == best),
                    None => mark.apply("-", width, false),
                }
            });
            numbers.collect::<Vec<_>>().join(" ")
        };
        (0..METRICS.len()).map(line).collect::<Vec<_>>().join("\n")
    };

    let mut table = Table::new();
    table.load_style(UTF8_FULL.with_solid_inner_borders());
    table.set_header(["load \\ store"].into_iter().chain(stores.iter().copied()));
    for &load in &loads {
        let cells = stores.iter().map(|&store| cell(load, store));
        table.add_row([load.to_string()].into_iter().chain(cells));
    }
    println!("{table}");
}

// How the lowest numbers stand out: bold green in a terminal, a `*` after them elsewhere, such as
// in a file, where escape codes would show as text.
#[derive(Clone, Copy)]
enum Mark {
    Bold,
    Star,
}

impl Mark {
    fn for_stdout() -> Self {
        if io::stdout().is_terminal() {
            Self::Bold
        } else {
            Self::Star
        }
    }

    // The mark, as it looks.
    fn name(self) -> String {
        match self {
            Self::Bold => style("Bold green").bold().green().to_string(),
            Self::Star => "*".to_string(),
        }
    }

    // `number`, right-aligned in `width` and marked if it's the `best`, with room after it for a
    // `*`.
    fn apply(self, number: &str, width: usize, best: bool) -> String {
        let pad = " ".repeat(width.saturating_sub(number.len()));
        match (self, best) {
            (Self::Bold, true) => format!("{pad}{} ", style(number).bold().green()),
            (Self::Star, true) => format!("{pad}{number}*"),
            (_, false) => format!("{pad}{number} "),
        }
    }
}

// Each item once, in the order they first come.
fn distinct<T: PartialEq>(items: impl Iterator<Item = T>) -> Vec<T> {
    let mut seen = Vec::new();
    for item in items {
        if !seen.contains(&item) {
            seen.push(item);
        }
    }
    seen
}

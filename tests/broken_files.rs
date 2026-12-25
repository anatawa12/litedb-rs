// Broken files must be reported as errors, never panic.

use std::panic;
use vrc_get_litedb::file_io::LiteDBFile;

struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn mutate(&mut self, data: &mut [u8], max_changes: usize) {
        for _ in 0..1 + self.below(max_changes) {
            let i = self.below(data.len());
            data[i] = match self.below(4) {
                0 => 0,
                1 => 0xff,
                _ => self.next() as u8,
            };
        }
    }
}

// parses and, if it is parsed, serializes and parses again
fn round_trip(data: &[u8]) {
    if let Ok(db) = LiteDBFile::parse(data) {
        LiteDBFile::parse(&db.serialize()).expect("serialized file must parse");
    }
}

fn assert_no_panic(name: &str, f: impl Fn(&mut XorShift)) {
    let mut rng = XorShift(0x2545_f491_4f6c_dd1d);
    for i in 0..3000 {
        let seed = rng.0;
        if panic::catch_unwind(panic::AssertUnwindSafe(|| f(&mut rng))).is_err() {
            panic!("{name}: iteration {i} with seed {seed:#x} panicked");
        }
    }
}

#[test]
fn broken_data_file() {
    for (name, data) in [
        ("vcc.liteDb", &include_bytes!("vcc.liteDb")[..]),
        ("issue_8.liteDb", &include_bytes!("issue_8.liteDb")[..]),
    ] {
        assert_no_panic(name, |rng| {
            let mut data = data.to_vec();
            rng.mutate(&mut data, 32);
            round_trip(&data);
        });
    }
}

#[test]
fn broken_log_file() {
    const PAGE_SIZE: usize = 8192;
    let data = include_bytes!("vcc.liteDb");
    assert_no_panic("vcc.liteDb with log", |rng| {
        // every page is in one committed transaction
        let mut log = data.to_vec();
        for page in log.chunks_mut(PAGE_SIZE) {
            page[14..18].copy_from_slice(&1u32.to_le_bytes());
            page[18] = 1;
        }
        rng.mutate(&mut log, 8);
        if let Ok(applied) = LiteDBFile::apply_log(data, &log) {
            round_trip(&applied);
        }
    });
}

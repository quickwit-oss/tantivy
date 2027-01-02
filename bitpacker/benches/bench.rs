use std::cell::RefCell;

use binggan::{BenchRunner, black_box};
use rand::rngs::StdRng;
use rand::seq::IteratorRandom;
use rand::{Rng, SeedableRng};
use tantivy_bitpacker::{BitPacker, BitUnpacker, BlockedBitpacker};

const N: usize = 65_536;

fn create_bitpacked_data(bit_width: u8, num_els: u32) -> Vec<u8> {
    let mut bitpacker = BitPacker::new();
    let mut buffer = Vec::new();
    for _ in 0..num_els {
        bitpacker.write(0u64, bit_width, &mut buffer).unwrap();
        bitpacker.flush(&mut buffer).unwrap();
    }
    buffer
}

const LEGACY_N: usize = 100_000;
const LEGACY_MAX_VAL: u64 = 1_000;
const LEGACY_BIT_WIDTH: u8 = 10; // 2^10 = 1024 > LEGACY_MAX_VAL

fn create_legacy_packed_data() -> (BitUnpacker, Vec<u8>) {
    let mut bitpacker = BitPacker::new();
    let mut data = Vec::new();
    for i in 0..LEGACY_N as u64 {
        let val = i * LEGACY_MAX_VAL / LEGACY_N as u64;
        bitpacker.write(val, LEGACY_BIT_WIDTH, &mut data).unwrap();
    }
    bitpacker.close(&mut data).unwrap();
    (BitUnpacker::new(LEGACY_BIT_WIDTH), data)
}

fn make_packed(bit_width: u8, num_els: usize, seed: u8) -> (BitUnpacker, Vec<u64>, Vec<u8>) {
    let mut rng = StdRng::from_seed([seed; 32]);
    let mask = if bit_width == 64 {
        u64::MAX
    } else {
        (1u64 << bit_width) - 1
    };
    let vals: Vec<u64> = (0..num_els).map(|_| rng.random::<u64>() & mask).collect();
    let mut bitpacker = BitPacker::new();
    let mut data = Vec::with_capacity((num_els * bit_width as usize).div_ceil(8) + 8);
    for &v in &vals {
        bitpacker.write(v, bit_width, &mut data).unwrap();
    }
    bitpacker.close(&mut data).unwrap();
    (BitUnpacker::new(bit_width), vals, data)
}

fn bench_bitpacking(runner: &mut BenchRunner) {
    let bit_width = 3;
    let num_els = 1_000_000u32;
    let bit_unpacker = BitUnpacker::new(bit_width);
    let data = create_bitpacked_data(bit_width, num_els);
    let mut rng = StdRng::from_seed([7u8; 32]);
    let idxs: Vec<u32> = (0..num_els).choose_multiple(&mut rng, 100_000);
    runner.bench_function("bitpacking_read", move |_| {
        let mut out = 0u64;
        for &idx in &idxs {
            out = out.wrapping_add(bit_unpacker.get(idx, &data[..]));
        }
        black_box(out);
    });
}

fn bench_blocked_bitpacker(runner: &mut BenchRunner) {
    let mut group = runner.new_group();
    group.set_name("blocked_bitpacker");

    let mut blocked_bitpacker = BlockedBitpacker::new();
    for val in 0..=21_500u64 {
        blocked_bitpacker.add(val * val);
    }

    let bp_read = blocked_bitpacker.clone();
    group.register("blockedbitp_read", move |_| {
        let mut out = 0u64;
        for val in 0..=21_500 {
            out = out.wrapping_add(bp_read.get(val));
        }
        black_box(out);
    });

    group.register("blockedbitp_iter", move |_| {
        let mut out = 0u64;
        for val in blocked_bitpacker.iter() {
            out = out.wrapping_add(val);
        }
        black_box(out);
    });

    group.register("blockedbitp_create", |_| {
        let mut blocked_bitpacker = BlockedBitpacker::new();
        for val in 0..=21_500u64 {
            blocked_bitpacker.add(val * val);
        }
        black_box(blocked_bitpacker);
    });

    group.run();
}

fn bench_legacy_filter_vec(runner: &mut BenchRunner) {
    let mut group = runner.new_group();
    group.set_name("filter_vec");

    let (unpacker, data) = create_legacy_packed_data();
    let positions = RefCell::new(Vec::with_capacity(LEGACY_N));
    group.register("filter_vec_dense", move |_| {
        unpacker.get_ids_for_value_range(
            250..=750,
            0..LEGACY_N as u32,
            &data,
            &mut positions.borrow_mut(),
        );
        black_box(positions.borrow().len());
    });

    let (unpacker, data) = create_legacy_packed_data();
    let positions = RefCell::new(Vec::with_capacity(LEGACY_N));
    group.register("filter_vec_sparse", move |_| {
        unpacker.get_ids_for_value_range(
            0..=50,
            0..LEGACY_N as u32,
            &data,
            &mut positions.borrow_mut(),
        );
        black_box(positions.borrow().len());
    });

    let (unpacker, data) = create_legacy_packed_data();
    let positions = RefCell::new(Vec::with_capacity(LEGACY_N));
    group.register("filter_vec_full", move |_| {
        unpacker.get_ids_for_value_range(
            0..=LEGACY_MAX_VAL,
            0..LEGACY_N as u32,
            &data,
            &mut positions.borrow_mut(),
        );
        black_box(positions.borrow().len());
    });

    group.run();
}

fn bench_bitpacker_write(runner: &mut BenchRunner) {
    let mut group = runner.new_group();
    group.set_name("bitpacker_write");

    for &bw in &[1u8, 5, 8, 12, 16, 24, 32, 48, 64] {
        let (_, vals, _) = make_packed(bw, 16_384, bw);
        let buf = RefCell::new(Vec::with_capacity(16_384 * 8));
        group.register(format!("write_16k_bw{bw}"), move |_| {
            let mut out = buf.borrow_mut();
            out.clear();
            let mut packer = BitPacker::new();
            for &v in &vals {
                packer.write(v, bw, &mut *out).unwrap();
            }
            packer.close(&mut *out).unwrap();
            black_box(out.len());
        });
    }
    group.run();
}

fn bench_bitunpacker_random_and_pair(runner: &mut BenchRunner) {
    let mut rng = StdRng::from_seed([99u8; 32]);
    let idxs: Vec<u32> = (0..32_768)
        .map(|_| rng.random_range(0..(N as u32 - 2)))
        .collect();

    let mut group = runner.new_group();
    group.set_name("bitunpacker_get_random");

    for &bw in &[1u8, 3, 5, 8, 12, 16, 24, 32, 48, 64] {
        let (unpacker, _, data) = make_packed(bw, N, bw.wrapping_add(10));
        let idxs_clone = idxs.clone();
        group.register(format!("get_32k_bw{bw}"), move |_| {
            let mut out = 0u64;
            for &idx in &idxs_clone {
                out = out.wrapping_add(unpacker.get(idx, &data));
            }
            black_box(out);
        });
    }
    group.run();
    drop(group);

    let mut pair_group = runner.new_group();
    pair_group.set_name("bitunpacker_get_pair");
    for &bw in &[5u8, 12, 16, 24, 32, 48, 64] {
        let (unpacker, _, data) = make_packed(bw, N, bw.wrapping_add(20));
        let idxs_clone = idxs.clone();
        pair_group.register(format!("get_pair_32k_bw{bw}"), move |_| {
            let mut out = 0u64;
            for &idx in &idxs_clone {
                let (a, b) = unpacker.get_pair(idx, &data);
                out = out.wrapping_add(a).wrapping_add(b);
            }
            black_box(out);
        });
    }
    pair_group.run();
}

fn bench_bitunpacker_get_range(runner: &mut BenchRunner) {
    let mut group = runner.new_group();
    group.set_name("bitunpacker_get_range");

    for &bw in &[1u8, 5, 8, 12, 16, 24, 32, 48, 64] {
        let (unpacker, _, data) = make_packed(bw, N, bw.wrapping_add(30));
        let out_buf = RefCell::new(vec![0u64; 1024]);
        group.register(format!("get_range_1k_x64_bw{bw}"), move |_| {
            let mut buf = out_buf.borrow_mut();
            let mut acc = 0u64;
            for block in 0..64u32 {
                unpacker.get_range(block * 1024, &data, &mut buf);
                acc = acc.wrapping_add(buf[0]).wrapping_add(buf[1023]);
            }
            black_box(acc);
        });
    }

    let mut rng = StdRng::from_seed([101u8; 32]);
    let rand_starts: Vec<u32> = (0..512)
        .map(|_| rng.random_range(0..(N as u32 - 64)))
        .collect();
    for &bw in &[1u8, 5, 8, 12, 16, 24, 32, 48, 64] {
        let (unpacker, _, data) = make_packed(bw, N, bw.wrapping_add(50));
        let starts = rand_starts.clone();
        let out_buf = RefCell::new([0u64; 64]);
        group.register(format!("get_range_64_rand_bw{bw}"), move |_| {
            let mut buf = out_buf.borrow_mut();
            let mut acc = 0u64;
            for &start in &starts {
                unpacker.get_range(start, &data, &mut buf[..]);
                acc = acc.wrapping_add(buf[0]).wrapping_add(buf[63]);
            }
            black_box(acc);
        });
    }

    group.run();
}

fn bench_bitunpacker_filter(runner: &mut BenchRunner) {
    let mut group = runner.new_group();
    group.set_name("bitunpacker_filter");

    for &bw in &[1u8, 8, 10, 16, 24, 32, 48] {
        let max_val = (1u64 << bw) - 1;
        let (unpacker, _, data) = make_packed(bw, N, bw.wrapping_add(40));

        let positions = RefCell::new(Vec::with_capacity(N));
        let dense_lo = max_val / 4;
        let dense_hi = (max_val * 3) / 4;
        let d1 = data.clone();
        group.register(format!("filter_dense_50pct_bw{bw}"), move |_| {
            let mut pos = positions.borrow_mut();
            unpacker.get_ids_for_value_range(dense_lo..=dense_hi, 0..N as u32, &d1, &mut pos);
            black_box(pos.len());
        });

        let positions = RefCell::new(Vec::with_capacity(N));
        let sparse_hi = max_val / 20;
        let d2 = data.clone();
        group.register(format!("filter_sparse_5pct_bw{bw}"), move |_| {
            let mut pos = positions.borrow_mut();
            unpacker.get_ids_for_value_range(0..=sparse_hi, 0..N as u32, &d2, &mut pos);
            black_box(pos.len());
        });

        if matches!(bw, 8 | 10 | 16 | 32) {
            let positions = RefCell::new(Vec::with_capacity(N));
            group.register(format!("filter_unaligned_bw{bw}"), move |_| {
                let mut pos = positions.borrow_mut();
                unpacker.get_ids_for_value_range(
                    dense_lo..=dense_hi,
                    3..(N as u32 - 5),
                    &data,
                    &mut pos,
                );
                black_box(pos.len());
            });
        }
    }
    group.run();
}

fn main() {
    let mut runner = BenchRunner::new();
    bench_bitpacking(&mut runner);
    bench_blocked_bitpacker(&mut runner);
    bench_legacy_filter_vec(&mut runner);
    bench_bitpacker_write(&mut runner);
    bench_bitunpacker_random_and_pair(&mut runner);
    bench_bitunpacker_get_range(&mut runner);
    bench_bitunpacker_filter(&mut runner);
}

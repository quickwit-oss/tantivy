use std::ops::RangeInclusive;
use std::sync::Arc;

use binggan::{InputGroup, black_box};
use common::OwnedBytes;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng, random};
use tantivy_columnar::ColumnValues;

// TODO does this make sense for IPv6 ?
fn generate_random() -> Vec<u64> {
    let mut permutation: Vec<u64> = (0u64..100_000u64)
        .map(|el| el + random::<u16>() as u64)
        .collect();
    permutation.shuffle(&mut StdRng::from_seed([1u8; 32]));
    permutation
}

fn get_u128_column_random() -> Arc<dyn ColumnValues<u128>> {
    let permutation = generate_random();
    let permutation = permutation.iter().map(|el| *el as u128).collect::<Vec<_>>();
    get_u128_column_from_data(&permutation)
}

fn get_u128_column_from_data(data: &[u128]) -> Arc<dyn ColumnValues<u128>> {
    let mut out = vec![];
    tantivy_columnar::column_values::serialize_column_values_u128(&data, &mut out).unwrap();
    let out = OwnedBytes::new(out);
    tantivy_columnar::column_values::open_u128_mapped::<u128>(out).unwrap()
}

const FIFTY_PERCENT_RANGE: RangeInclusive<u64> = 1..=50;
const SINGLE_ITEM: u64 = 90;
const SINGLE_ITEM_RANGE: RangeInclusive<u64> = 90..=90;

fn get_data_50percent_item() -> Vec<u128> {
    let mut rng = StdRng::from_seed([1u8; 32]);

    let mut data = vec![];
    for _ in 0..300_000 {
        let val = rng.random_range(1..=100);
        data.push(val);
    }
    data.push(SINGLE_ITEM);
    data.shuffle(&mut rng);
    data.iter().map(|el| *el as u128).collect::<Vec<_>>()
}

fn generate_merged_linear_runs(num_runs: usize, docs_per_run: u32) -> (Vec<u128>, Vec<u128>) {
    let mut rng = StdRng::from_seed([42u8; 32]);
    let mut bases = Vec::with_capacity(num_runs);
    let mut data = Vec::with_capacity(num_runs * docs_per_run as usize);
    for _ in 0..num_runs {
        let base: u128 = rng.random::<u128>() & !(1u128 << 127);
        bases.push(base);
        data.extend(base..base + docs_per_run as u128);
    }
    (bases, data)
}

fn get_compact_space_column(data: &[u128]) -> (usize, Arc<dyn ColumnValues<u128>>) {
    let mut out = Vec::new();
    tantivy_columnar::column_values::serialize_column_values_u128_compact_space(&data, &mut out)
        .unwrap();
    let len = out.len();
    let col =
        tantivy_columnar::column_values::open_u128_mapped::<u128>(OwnedBytes::new(out)).unwrap();
    (len, col)
}

fn get_linear_runs_column(data: &[u128]) -> (usize, Arc<dyn ColumnValues<u128>>) {
    let mut out = Vec::new();
    tantivy_columnar::column_values::serialize_column_values_u128(&data, &mut out).unwrap();
    let len = out.len();
    let col =
        tantivy_columnar::column_values::open_u128_mapped::<u128>(OwnedBytes::new(out)).unwrap();
    (len, col)
}

fn main() {
    let data = get_data_50percent_item();
    let column_range = get_u128_column_from_data(&data);
    let column_random = get_u128_column_random();

    // 60 merged segments × 10,000 sequential u128 IDs = 600,000 docs.
    const NUM_RUNS: usize = 60;
    const DOCS_PER_RUN: u32 = 10_000;
    let (bases, linear_data) = generate_merged_linear_runs(NUM_RUNS, DOCS_PER_RUN);
    let (cs_bytes, col_linear_cs) = get_compact_space_column(&linear_data);
    let (lr_bytes, col_linear_lr) = get_linear_runs_column(&linear_data);
    println!(
        "600k u128 linear-runs serialized size: CompactSpace = {cs_bytes} B, LinearRuns = \
         {lr_bytes} B ({:.0}x smaller)",
        cs_bytes as f64 / lr_bytes as f64
    );
    let target_id = bases[NUM_RUNS / 2] + (DOCS_PER_RUN / 2) as u128;
    let batch_100_ids: Vec<u128> = (0..100)
        .map(|i| bases[i % NUM_RUNS] + ((i as u32 * 97) % DOCS_PER_RUN) as u128)
        .collect();

    struct Inputs {
        data: Vec<u128>,
        column_range: Arc<dyn ColumnValues<u128>>,
        column_random: Arc<dyn ColumnValues<u128>>,
        linear_data: Vec<u128>,
        col_linear_cs: Arc<dyn ColumnValues<u128>>,
        col_linear_lr: Arc<dyn ColumnValues<u128>>,
        target_id: u128,
        batch_100_ids: Vec<u128>,
    }

    let inputs = Inputs {
        data,
        column_range,
        column_random,
        linear_data,
        col_linear_cs,
        col_linear_lr,
        target_id,
        batch_100_ids,
    };
    let mut group: InputGroup<Inputs> =
        InputGroup::new_with_inputs(vec![("u128 benches".to_string(), inputs)]);

    group.register(
        "intfastfield_getrange_u128_50percent_hit",
        |inp: &Inputs| {
            let mut positions = Vec::new();
            inp.column_range.get_row_ids_for_value_range(
                *FIFTY_PERCENT_RANGE.start() as u128..=*FIFTY_PERCENT_RANGE.end() as u128,
                0..inp.data.len() as u32,
                &mut positions,
            );
            black_box(positions.len());
        },
    );

    group.register("intfastfield_getrange_u128_single_hit", |inp: &Inputs| {
        let mut positions = Vec::new();
        inp.column_range.get_row_ids_for_value_range(
            *SINGLE_ITEM_RANGE.start() as u128..=*SINGLE_ITEM_RANGE.end() as u128,
            0..inp.data.len() as u32,
            &mut positions,
        );
        black_box(positions.len());
    });

    group.register("intfastfield_getrange_u128_hit_all", |inp: &Inputs| {
        let mut positions = Vec::new();
        inp.column_range.get_row_ids_for_value_range(
            0..=u128::MAX,
            0..inp.data.len() as u32,
            &mut positions,
        );
        black_box(positions.len());
    });

    group.register("intfastfield_scan_all_fflookup_u128", |inp: &Inputs| {
        let mut a = 0u128;
        for i in 0u64..inp.column_random.num_vals() as u64 {
            a += inp.column_random.get_val(i as u32);
        }
        black_box(a);
    });

    group.register("intfastfield_jumpy_stride5_u128", |inp: &Inputs| {
        let n = inp.column_random.num_vals();
        let mut a = 0u128;
        for i in (0..n / 5).map(|val| val * 5) {
            a += inp.column_random.get_val(i);
        }
        black_box(a);
    });

    // --- 600k u128 merged linear runs: CompactSpace vs LinearRuns ---
    group.register(
        "linear_runs_600k_serialize_compact_space",
        |inp: &Inputs| {
            let mut out = Vec::new();
            let slice = inp.linear_data.as_slice();
            tantivy_columnar::column_values::serialize_column_values_u128_compact_space(
                &slice, &mut out,
            )
            .unwrap();
            black_box(out.len());
        },
    );
    group.register("linear_runs_600k_serialize_linear_runs", |inp: &Inputs| {
        let mut out = Vec::new();
        let slice = inp.linear_data.as_slice();
        tantivy_columnar::column_values::serialize_column_values_u128(&slice, &mut out).unwrap();
        black_box(out.len());
    });
    group.register("linear_runs_600k_scan_all_compact_space", |inp: &Inputs| {
        let mut a = 0u128;
        for i in 0..inp.col_linear_cs.num_vals() {
            a = a.wrapping_add(inp.col_linear_cs.get_val(i));
        }
        black_box(a);
    });
    group.register("linear_runs_600k_scan_all_linear_runs", |inp: &Inputs| {
        let mut a = 0u128;
        for i in 0..inp.col_linear_lr.num_vals() {
            a = a.wrapping_add(inp.col_linear_lr.get_val(i));
        }
        black_box(a);
    });
    group.register(
        "linear_runs_600k_single_hit_compact_space",
        |inp: &Inputs| {
            let mut positions = Vec::new();
            inp.col_linear_cs.get_row_ids_for_value_range(
                inp.target_id..=inp.target_id,
                0..inp.col_linear_cs.num_vals(),
                &mut positions,
            );
            black_box(positions.len());
        },
    );
    group.register("linear_runs_600k_single_hit_linear_runs", |inp: &Inputs| {
        let mut positions = Vec::new();
        inp.col_linear_lr.get_row_ids_for_value_range(
            inp.target_id..=inp.target_id,
            0..inp.col_linear_lr.num_vals(),
            &mut positions,
        );
        black_box(positions.len());
    });
    group.register("linear_runs_600k_batch100_compact_space", |inp: &Inputs| {
        let mut positions = Vec::new();
        let n = inp.col_linear_cs.num_vals();
        for &id in &inp.batch_100_ids {
            inp.col_linear_cs
                .get_row_ids_for_value_range(id..=id, 0..n, &mut positions);
        }
        black_box(positions.len());
    });
    group.register("linear_runs_600k_batch100_linear_runs", |inp: &Inputs| {
        let mut positions = Vec::new();
        let n = inp.col_linear_lr.num_vals();
        for &id in &inp.batch_100_ids {
            inp.col_linear_lr
                .get_row_ids_for_value_range(id..=id, 0..n, &mut positions);
        }
        black_box(positions.len());
    });

    group.run();
}

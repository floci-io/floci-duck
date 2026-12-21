use crate::egress::{Allowed, Egress};
use crate::models::{ArrowIpc, ArrowIpcBatch, Column, ExecuteRequest, QueryRequest, QueryResult};
use crate::session::{LOCKED_SETUP_ONLY_VIEWS, Prepared, Refused, Session, defines_view};
use duckdb::Connection;
use duckdb::arrow::array::{
    Array as ArrowArray, BinaryArray, BooleanArray, Decimal128Array, FixedSizeBinaryArray,
    FixedSizeListArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    LargeBinaryArray, LargeListArray, LargeStringArray, ListArray, MapArray, StringArray,
    StructArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use duckdb::arrow::datatypes::{DataType, Schema};
use duckdb::arrow::util::display::{ArrayFormatter, FormatOptions};
use duckdb::core::{DataChunkHandle, Inserter, LogicalTypeId};
use duckdb::types::DuckString;
use duckdb::vscalar::{ScalarFunctionSignature, VScalar};
use duckdb::vtab::arrow::WritableVector;
use std::env;
use std::ffi::CStr;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use tracing::{debug, info, warn};
use zetasketch_rs::{Aggregator, HyperLogLogPlusPlus};

struct FlociByteLength;

impl VScalar for FlociByteLength {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let len = input.len();
        let vector = input.flat_vector(0);
        let values = unsafe { vector.as_slice_with_len::<duckdb::ffi::duckdb_string_t>(len) };
        let mut output = output.flat_vector();
        for (index, value) in values.iter().enumerate() {
            if vector.row_is_null(index as u64) {
                output.set_null(index);
                continue;
            }
            let mut value = *value;
            unsafe {
                *output.as_mut_ptr::<i64>().add(index) =
                    DuckString::new(&mut value).as_bytes().len() as i64;
            }
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        vec![LogicalTypeId::Varchar, LogicalTypeId::Blob]
            .into_iter()
            .map(|input| {
                ScalarFunctionSignature::exact(vec![input.into()], LogicalTypeId::Bigint.into())
            })
            .collect()
    }
}

struct FlociLength;

impl VScalar for FlociLength {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use duckdb::ffi;

        let input_vector = unsafe { ffi::duckdb_data_chunk_get_vector(input.get_ptr(), 0) };
        let mut input_type = unsafe { ffi::duckdb_vector_get_column_type(input_vector) };
        let input_type_id = LogicalTypeId::from(unsafe { ffi::duckdb_get_type_id(input_type) });
        let vector = input.flat_vector(0);
        let values =
            unsafe { vector.as_slice_with_len::<duckdb::ffi::duckdb_string_t>(input.len()) };
        let mut output = output.flat_vector();
        for (index, value) in values.iter().enumerate() {
            if vector.row_is_null(index as u64) {
                output.set_null(index);
                continue;
            }
            let mut value = *value;
            let mut value = DuckString::new(&mut value);
            let length = if input_type_id == LogicalTypeId::Blob {
                value.as_bytes().len()
            } else {
                value.as_str().chars().count()
            };
            unsafe {
                *output.as_mut_ptr::<i64>().add(index) = length as i64;
            }
        }
        unsafe {
            ffi::duckdb_destroy_logical_type(&mut input_type);
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        vec![LogicalTypeId::Varchar, LogicalTypeId::Blob]
            .into_iter()
            .map(|input| {
                ScalarFunctionSignature::exact(vec![input.into()], LogicalTypeId::Bigint.into())
            })
            .collect()
    }
}

struct BlobShiftLeft;

impl VScalar for BlobShiftLeft {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let len = input.len();
        let blobs = input.flat_vector(0);
        let shifts = input.flat_vector(1);
        let values = unsafe { blobs.as_slice_with_len::<duckdb::ffi::duckdb_string_t>(len) };
        let shift_values = unsafe { shifts.as_slice_with_len::<i64>(len) };
        let mut output = output.flat_vector();
        for (index, value) in values.iter().enumerate() {
            if blobs.row_is_null(index as u64) || shifts.row_is_null(index as u64) {
                output.set_null(index);
                continue;
            }
            let shift = shift_values[index];
            if shift < 0 {
                return Err("BYTES shift count must not be negative".into());
            }
            let mut value = *value;
            let source = DuckString::new(&mut value).as_bytes();
            let mut shifted = vec![0; source.len()];
            let byte_shift = (shift / 8) as usize;
            let bit_shift = (shift % 8) as u32;
            for (target, byte) in shifted.iter_mut().enumerate() {
                let source_index = target + byte_shift;
                if source_index >= source.len() {
                    break;
                }
                *byte = source[source_index] << bit_shift;
                if bit_shift != 0 && source_index + 1 < source.len() {
                    *byte |= source[source_index + 1] >> (8 - bit_shift);
                }
            }
            output.insert(index, &shifted);
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        vec![ScalarFunctionSignature::exact(
            vec![LogicalTypeId::Blob.into(), LogicalTypeId::Bigint.into()],
            LogicalTypeId::Blob.into(),
        )]
    }
}

struct BlobBitAnd;

impl VScalar for BlobBitAnd {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let len = input.len();
        let left = input.flat_vector(0);
        let right = input.flat_vector(1);
        let left_values = unsafe { left.as_slice_with_len::<duckdb::ffi::duckdb_string_t>(len) };
        let right_values = unsafe { right.as_slice_with_len::<duckdb::ffi::duckdb_string_t>(len) };
        let mut output = output.flat_vector();
        for index in 0..len {
            if left.row_is_null(index as u64) || right.row_is_null(index as u64) {
                output.set_null(index);
                continue;
            }
            let mut left_value = left_values[index];
            let mut right_value = right_values[index];
            let left_bytes = DuckString::new(&mut left_value).as_bytes();
            let right_bytes = DuckString::new(&mut right_value).as_bytes();
            if left_bytes.len() != right_bytes.len() {
                return Err("BYTES bitwise operands must have equal lengths".into());
            }
            let value: Vec<u8> = left_bytes
                .iter()
                .zip(right_bytes)
                .map(|(left, right)| left & right)
                .collect();
            output.insert(index, &value);
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        vec![ScalarFunctionSignature::exact(
            vec![LogicalTypeId::Blob.into(), LogicalTypeId::Blob.into()],
            LogicalTypeId::Blob.into(),
        )]
    }
}

struct BlobBitCount;

impl VScalar for BlobBitCount {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let len = input.len();
        let vector = input.flat_vector(0);
        let values = unsafe { vector.as_slice_with_len::<duckdb::ffi::duckdb_string_t>(len) };
        let mut output = output.flat_vector();
        for (index, value) in values.iter().enumerate() {
            if vector.row_is_null(index as u64) {
                output.set_null(index);
                continue;
            }
            let mut value = *value;
            let count: i64 = DuckString::new(&mut value)
                .as_bytes()
                .iter()
                .map(|byte| i64::from(byte.count_ones()))
                .sum();
            unsafe { *output.as_mut_ptr::<i64>().add(index) = count };
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        vec![ScalarFunctionSignature::exact(
            vec![LogicalTypeId::Blob.into()],
            LogicalTypeId::Bigint.into(),
        )]
    }
}

struct BlobRepeat;

impl VScalar for BlobRepeat {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let len = input.len();
        let values_vector = input.flat_vector(0);
        let counts_vector = input.flat_vector(1);
        let values =
            unsafe { values_vector.as_slice_with_len::<duckdb::ffi::duckdb_string_t>(len) };
        let counts = unsafe { counts_vector.as_slice_with_len::<i64>(len) };
        let mut output = output.flat_vector();
        for (index, value) in values.iter().enumerate() {
            if values_vector.row_is_null(index as u64) || counts_vector.row_is_null(index as u64) {
                output.set_null(index);
                continue;
            }
            if counts[index] < 0 {
                return Err("BYTES repeat count must not be negative".into());
            }
            let mut value = *value;
            output.insert(
                index,
                DuckString::new(&mut value)
                    .as_bytes()
                    .repeat(counts[index] as usize)
                    .as_slice(),
            );
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        vec![ScalarFunctionSignature::exact(
            vec![LogicalTypeId::Blob.into(), LogicalTypeId::Bigint.into()],
            LogicalTypeId::Blob.into(),
        )]
    }
}

struct BlobConcat;

impl VScalar for BlobConcat {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let vectors: Vec<_> = (0..input.num_columns())
            .map(|column| input.flat_vector(column))
            .collect();
        let values: Vec<_> = vectors
            .iter()
            .map(|vector| unsafe {
                vector.as_slice_with_len::<duckdb::ffi::duckdb_string_t>(input.len())
            })
            .collect();
        let mut output = output.flat_vector();
        for index in 0..input.len() {
            if vectors
                .iter()
                .any(|vector| vector.row_is_null(index as u64))
            {
                output.set_null(index);
                continue;
            }
            let mut concatenated = Vec::new();
            for column in &values {
                let mut value = column[index];
                concatenated.extend_from_slice(DuckString::new(&mut value).as_bytes());
            }
            output.insert(index, &concatenated);
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        (2..=8)
            .map(|arity| {
                ScalarFunctionSignature::exact(
                    (0..arity).map(|_| LogicalTypeId::Blob.into()).collect(),
                    LogicalTypeId::Blob.into(),
                )
            })
            .collect()
    }
}

// ── HLL++ aggregates ─────────────────────────────────────────────────────────
//
// HLL_COUNT.INIT, HLL_COUNT.MERGE and HLL_COUNT.MERGE_PARTIAL are aggregates in BigQuery, and the
// shims are aggregates too: the sketch lives in the aggregate state and is updated row by row, so
// a group is sketched as its rows arrive instead of being collected into a list first.

/// One aggregate state: the sketch built so far, the precision it was built with, and whether an
/// error was already reported for it (in which case the remaining rows are ignored).
#[repr(C)]
#[derive(Default)]
struct HllState {
    sketch: Option<HyperLogLogPlusPlus>,
    precision: i32,
    failed: bool,
}

unsafe extern "C" fn hll_state_size(
    _info: duckdb::ffi::duckdb_function_info,
) -> duckdb::ffi::idx_t {
    std::mem::size_of::<HllState>() as duckdb::ffi::idx_t
}

unsafe extern "C" fn hll_state_init(
    _info: duckdb::ffi::duckdb_function_info,
    state: duckdb::ffi::duckdb_aggregate_state,
) {
    unsafe { state.cast::<HllState>().write(HllState::default()) };
}

unsafe extern "C" fn hll_state_destroy(
    states: *mut duckdb::ffi::duckdb_aggregate_state,
    count: duckdb::ffi::idx_t,
) {
    for index in 0..count as usize {
        let state = unsafe { *states.add(index) }.cast::<HllState>();
        unsafe { std::ptr::drop_in_place(state) };
    }
}

unsafe fn set_hll_error(info: duckdb::ffi::duckdb_function_info, message: &str) {
    if let Ok(text) = std::ffi::CString::new(message) {
        unsafe { duckdb::ffi::duckdb_aggregate_function_set_error(info, text.as_ptr()) };
    }
}

unsafe fn hll_write_blob(vector: duckdb::ffi::duckdb_vector, index: usize, bytes: &[u8]) {
    unsafe {
        duckdb::ffi::duckdb_vector_assign_string_element_len(
            vector,
            index as duckdb::ffi::idx_t,
            bytes.as_ptr().cast(),
            bytes.len() as duckdb::ffi::idx_t,
        )
    };
}

unsafe fn hll_write_i64(vector: duckdb::ffi::duckdb_vector, index: usize, value: i64) {
    let data = unsafe { duckdb::ffi::duckdb_vector_get_data(vector) }.cast::<i64>();
    unsafe { data.add(index).write(value) };
}

unsafe fn hll_write_null(vector: duckdb::ffi::duckdb_vector, index: usize) {
    unsafe { duckdb::ffi::duckdb_vector_ensure_validity_writable(vector) };
    let validity = unsafe { duckdb::ffi::duckdb_vector_get_validity(vector) };
    unsafe { duckdb::ffi::duckdb_validity_set_row_invalid(validity, index as duckdb::ffi::idx_t) };
}

unsafe extern "C" fn hll_init_update(
    info: duckdb::ffi::duckdb_function_info,
    chunk: duckdb::ffi::duckdb_data_chunk,
    states: *mut duckdb::ffi::duckdb_aggregate_state,
) {
    unsafe { hll_init_update_rows(info, chunk, states, None) };
}

/// `HLL_COUNT.INIT(value)` without a precision aggregates with BigQuery's default of 15.
unsafe extern "C" fn hll_init_default_update(
    info: duckdb::ffi::duckdb_function_info,
    chunk: duckdb::ffi::duckdb_data_chunk,
    states: *mut duckdb::ffi::duckdb_aggregate_state,
) {
    unsafe {
        hll_init_update_rows(
            info,
            chunk,
            states,
            Some(HyperLogLogPlusPlus::DEFAULT_NORMAL_PRECISION),
        )
    };
}

unsafe fn hll_init_update_rows(
    info: duckdb::ffi::duckdb_function_info,
    chunk: duckdb::ffi::duckdb_data_chunk,
    states: *mut duckdb::ffi::duckdb_aggregate_state,
    default_precision: Option<i32>,
) {
    let rows = unsafe { duckdb::ffi::duckdb_data_chunk_get_size(chunk) } as usize;
    let values = unsafe { duckdb::ffi::duckdb_data_chunk_get_vector(chunk, 0) };
    let mut values_type = unsafe { duckdb::ffi::duckdb_vector_get_column_type(values) };
    let values_kind = LogicalTypeId::from(unsafe { duckdb::ffi::duckdb_get_type_id(values_type) });
    let precisions = default_precision
        .is_none()
        .then(|| unsafe { duckdb::ffi::duckdb_data_chunk_get_vector(chunk, 1) });
    let precision_data = precisions
        .map(|vector| unsafe { duckdb::ffi::duckdb_vector_get_data(vector) }.cast::<i32>());

    for index in 0..rows {
        let state = unsafe { *states.add(index) }.cast::<HllState>();
        if unsafe { (*state).failed } || raw_vector_is_null(values, index) {
            continue;
        }
        let precision = match (default_precision, precision_data) {
            (Some(precision), _) => precision,
            (None, Some(data)) if !raw_vector_is_null(precisions.unwrap(), index) => unsafe {
                data.add(index).read()
            },
            _ => continue,
        };
        if let Err(message) = unsafe { hll_init_add(state, values, values_kind, index, precision) }
        {
            unsafe { set_hll_error(info, &message) };
            unsafe { (*state).failed = true };
        }
    }
    unsafe { duckdb::ffi::duckdb_destroy_logical_type(&mut values_type) };
}

unsafe fn hll_init_add(
    state: *mut HllState,
    values: duckdb::ffi::duckdb_vector,
    kind: LogicalTypeId,
    index: usize,
    precision: i32,
) -> Result<(), String> {
    if !(HyperLogLogPlusPlus::MINIMUM_PRECISION..=HyperLogLogPlusPlus::MAXIMUM_PRECISION)
        .contains(&precision)
    {
        return Err(format!(
            "Argument 2 to HLL_COUNT.INIT must be between {} and {}",
            HyperLogLogPlusPlus::MINIMUM_PRECISION,
            HyperLogLogPlusPlus::MAXIMUM_PRECISION
        ));
    }
    let state = unsafe { &mut *state };
    if state.sketch.is_none() {
        let builder = HyperLogLogPlusPlus::builder()
            .normal_precision(precision)
            .sparse_precision(hll_sparse_precision(precision));
        let sketch = match kind {
            LogicalTypeId::Varchar => builder.build_for_string(),
            LogicalTypeId::Blob => builder.build_for_bytes(),
            LogicalTypeId::Tinyint
            | LogicalTypeId::Smallint
            | LogicalTypeId::Integer
            | LogicalTypeId::Bigint => builder.build_for_u64(),
            other => return Err(format!("HLL_COUNT.INIT does not support {other:?}")),
        };
        state.sketch = Some(sketch.map_err(|error| error.to_string())?);
        state.precision = precision;
    } else if state.precision != precision {
        return Err("Argument 2 to HLL_COUNT.INIT must be constant".into());
    }

    let sketch = state.sketch.as_mut().expect("the sketch was just built");
    match kind {
        LogicalTypeId::Varchar => {
            let mut value =
                unsafe { raw_vector_value::<duckdb::ffi::duckdb_string_t>(values, index) };
            sketch.add_string(DuckString::new(&mut value).as_str().as_ref())
        }
        LogicalTypeId::Blob => {
            let mut value =
                unsafe { raw_vector_value::<duckdb::ffi::duckdb_string_t>(values, index) };
            sketch.add_bytes(DuckString::new(&mut value).as_bytes())
        }
        LogicalTypeId::Tinyint => {
            sketch.add_i64(unsafe { raw_vector_value::<i8>(values, index) } as i64)
        }
        LogicalTypeId::Smallint => {
            sketch.add_i64(unsafe { raw_vector_value::<i16>(values, index) } as i64)
        }
        LogicalTypeId::Integer => {
            sketch.add_i64(unsafe { raw_vector_value::<i32>(values, index) } as i64)
        }
        LogicalTypeId::Bigint => sketch.add_i64(unsafe { raw_vector_value::<i64>(values, index) }),
        other => return Err(format!("HLL_COUNT.INIT does not support {other:?}")),
    }
    .map_err(|error| error.to_string())
}

unsafe extern "C" fn hll_merge_update(
    info: duckdb::ffi::duckdb_function_info,
    chunk: duckdb::ffi::duckdb_data_chunk,
    states: *mut duckdb::ffi::duckdb_aggregate_state,
) {
    let rows = unsafe { duckdb::ffi::duckdb_data_chunk_get_size(chunk) } as usize;
    let values = unsafe { duckdb::ffi::duckdb_data_chunk_get_vector(chunk, 0) };

    for index in 0..rows {
        let state = unsafe { *states.add(index) }.cast::<HllState>();
        if unsafe { (*state).failed } || raw_vector_is_null(values, index) {
            continue;
        }
        let mut value = unsafe { raw_vector_value::<duckdb::ffi::duckdb_string_t>(values, index) };
        let sketch = match parse_hll(DuckString::new(&mut value).as_bytes()) {
            Ok(sketch) => sketch,
            Err(error) => {
                unsafe { set_hll_error(info, &error.to_string()) };
                unsafe { (*state).failed = true };
                continue;
            }
        };
        let state = unsafe { &mut *state };
        let error = match &mut state.sketch {
            Some(current) => current.merge_aggregator(sketch).err(),
            None => {
                state.sketch = Some(sketch);
                None
            }
        };
        if let Some(error) = error {
            unsafe { set_hll_error(info, &error.to_string()) };
            state.failed = true;
        }
    }
}

unsafe extern "C" fn hll_combine(
    info: duckdb::ffi::duckdb_function_info,
    source: *mut duckdb::ffi::duckdb_aggregate_state,
    target: *mut duckdb::ffi::duckdb_aggregate_state,
    count: duckdb::ffi::idx_t,
) {
    for index in 0..count as usize {
        let source = unsafe { *source.add(index) }.cast::<HllState>();
        let target = unsafe { *target.add(index) }.cast::<HllState>();
        let (source, target) = unsafe { (&*source, &mut *target) };
        if target.failed {
            continue;
        }
        // A source state that failed already reported the error that fails the query, so the
        // sketch it stopped updating is not merged into this one.
        if source.failed {
            target.failed = true;
            continue;
        }
        let error = match &mut target.sketch {
            // The source state keeps its own sketch and is destroyed by DuckDB afterwards.
            Some(current) => source
                .sketch
                .clone()
                .and_then(|sketch| current.merge_aggregator(sketch).err()),
            None => {
                target.sketch = source.sketch.clone();
                target.precision = source.precision;
                None
            }
        };
        // Sketches of incompatible types cannot be merged into one estimate; report it the way
        // update does instead of answering a count that leaves the source out.
        if let Some(error) = error {
            unsafe { set_hll_error(info, &error.to_string()) };
            target.failed = true;
        }
    }
}

unsafe extern "C" fn hll_init_finalize(
    info: duckdb::ffi::duckdb_function_info,
    source: *mut duckdb::ffi::duckdb_aggregate_state,
    result: duckdb::ffi::duckdb_vector,
    count: duckdb::ffi::idx_t,
    offset: duckdb::ffi::idx_t,
) {
    for row in 0..count as usize {
        let state = unsafe { &*source.add(row).read().cast::<HllState>() };
        let index = offset as usize + row;
        match state.sketch.clone() {
            Some(sketch) => match sketch.serialize_to_bytes() {
                Ok(bytes) => unsafe { hll_write_blob(result, index, &bytes) },
                Err(error) => {
                    unsafe { set_hll_error(info, &error.to_string()) };
                    unsafe { hll_write_null(result, index) };
                }
            },
            // No non-NULL rows: BigQuery's HLL_COUNT.INIT is NULL for that group.
            None => unsafe { hll_write_null(result, index) },
        }
    }
}

unsafe extern "C" fn hll_merge_finalize(
    info: duckdb::ffi::duckdb_function_info,
    source: *mut duckdb::ffi::duckdb_aggregate_state,
    result: duckdb::ffi::duckdb_vector,
    count: duckdb::ffi::idx_t,
    offset: duckdb::ffi::idx_t,
) {
    for row in 0..count as usize {
        let state = unsafe { &*source.add(row).read().cast::<HllState>() };
        let index = offset as usize + row;
        let estimate = match state.sketch.as_ref() {
            Some(sketch) => sketch.result().unwrap_or_else(|error| {
                unsafe { set_hll_error(info, &error.to_string()) };
                0
            }),
            None => 0,
        };
        unsafe { hll_write_i64(result, index, estimate) };
    }
}

unsafe extern "C" fn hll_merge_partial_finalize(
    info: duckdb::ffi::duckdb_function_info,
    source: *mut duckdb::ffi::duckdb_aggregate_state,
    result: duckdb::ffi::duckdb_vector,
    count: duckdb::ffi::idx_t,
    offset: duckdb::ffi::idx_t,
) {
    for row in 0..count as usize {
        let state = unsafe { &*source.add(row).read().cast::<HllState>() };
        let index = offset as usize + row;
        match state.sketch.clone() {
            Some(sketch) => match sketch.serialize_to_bytes() {
                Ok(bytes) => unsafe { hll_write_blob(result, index, &bytes) },
                Err(error) => {
                    unsafe { set_hll_error(info, &error.to_string()) };
                    unsafe { hll_write_null(result, index) };
                }
            },
            None => unsafe { hll_write_null(result, index) },
        }
    }
}

/// An owned C API handle, freed with its `destroy` function when it goes out of scope. DuckDB
/// copies a function into the set it is added to and the set into the catalog, so the handles
/// created here stay the caller's to destroy, and no return path may leak them.
struct OwnedHandle<T> {
    handle: T,
    destroy: unsafe extern "C" fn(*mut T),
}

impl<T> OwnedHandle<T> {
    unsafe fn new(handle: T, destroy: unsafe extern "C" fn(*mut T)) -> Self {
        Self { handle, destroy }
    }
}

impl<T> Drop for OwnedHandle<T> {
    fn drop(&mut self) {
        unsafe { (self.destroy)(&mut self.handle) };
    }
}

/// Registers the HLL++ aggregates on `database`. Function registration is database-scoped, so a
/// throwaway connection registers them for the connection the crate hands back.
fn register_sidecar_functions(database: duckdb::ffi::duckdb_database) -> anyhow::Result<()> {
    use duckdb::ffi;

    unsafe {
        let mut registrar: ffi::duckdb_connection = std::ptr::null_mut();
        if ffi::duckdb_connect(database, &mut registrar) != ffi::DuckDBSuccess {
            anyhow::bail!("could not open a connection to register the HLL aggregate functions");
        }
        let registrar = OwnedHandle::new(registrar, ffi::duckdb_disconnect);

        let init_set = OwnedHandle::new(
            ffi::duckdb_create_aggregate_function_set(c"floci_hll_init".as_ptr()),
            ffi::duckdb_destroy_aggregate_function_set,
        );
        // A DECIMAL argument matches none of these overloads and DuckDB answers with the binder
        // error for the call, which is how NUMERIC/BIGNUMERIC initialization is refused.
        for value_type in [
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_BIGINT,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_VARCHAR,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_BLOB,
        ] {
            let function = OwnedHandle::new(
                hll_aggregate_function(
                    c"floci_hll_init",
                    &[value_type, ffi::DUCKDB_TYPE_DUCKDB_TYPE_INTEGER],
                    ffi::DUCKDB_TYPE_DUCKDB_TYPE_BLOB,
                    Some(hll_init_update),
                    Some(hll_init_finalize),
                ),
                ffi::duckdb_destroy_aggregate_function,
            );
            if ffi::duckdb_add_aggregate_function_to_set(init_set.handle, function.handle)
                != ffi::DuckDBSuccess
            {
                anyhow::bail!("could not add the floci_hll_init overload for {value_type}");
            }
            let default_function = OwnedHandle::new(
                hll_aggregate_function(
                    c"floci_hll_init",
                    &[value_type],
                    ffi::DUCKDB_TYPE_DUCKDB_TYPE_BLOB,
                    Some(hll_init_default_update),
                    Some(hll_init_finalize),
                ),
                ffi::duckdb_destroy_aggregate_function,
            );
            if ffi::duckdb_add_aggregate_function_to_set(init_set.handle, default_function.handle)
                != ffi::DuckDBSuccess
            {
                anyhow::bail!("could not add the floci_hll_init(value) overload for {value_type}");
            }
        }
        if ffi::duckdb_register_aggregate_function_set(registrar.handle, init_set.handle)
            != ffi::DuckDBSuccess
        {
            anyhow::bail!("could not register floci_hll_init");
        }

        let merge_set = OwnedHandle::new(
            ffi::duckdb_create_aggregate_function_set(c"floci_hll_merge".as_ptr()),
            ffi::duckdb_destroy_aggregate_function_set,
        );
        let merge = OwnedHandle::new(
            hll_aggregate_function(
                c"floci_hll_merge",
                &[ffi::DUCKDB_TYPE_DUCKDB_TYPE_BLOB],
                ffi::DUCKDB_TYPE_DUCKDB_TYPE_BIGINT,
                Some(hll_merge_update),
                Some(hll_merge_finalize),
            ),
            ffi::duckdb_destroy_aggregate_function,
        );
        if ffi::duckdb_add_aggregate_function_to_set(merge_set.handle, merge.handle)
            != ffi::DuckDBSuccess
        {
            anyhow::bail!("could not add the floci_hll_merge overload");
        }
        if ffi::duckdb_register_aggregate_function_set(registrar.handle, merge_set.handle)
            != ffi::DuckDBSuccess
        {
            anyhow::bail!("could not register floci_hll_merge");
        }

        let partial_set = OwnedHandle::new(
            ffi::duckdb_create_aggregate_function_set(c"floci_hll_merge_partial".as_ptr()),
            ffi::duckdb_destroy_aggregate_function_set,
        );
        let partial = OwnedHandle::new(
            hll_aggregate_function(
                c"floci_hll_merge_partial",
                &[ffi::DUCKDB_TYPE_DUCKDB_TYPE_BLOB],
                ffi::DUCKDB_TYPE_DUCKDB_TYPE_BLOB,
                Some(hll_merge_update),
                Some(hll_merge_partial_finalize),
            ),
            ffi::duckdb_destroy_aggregate_function,
        );
        if ffi::duckdb_add_aggregate_function_to_set(partial_set.handle, partial.handle)
            != ffi::DuckDBSuccess
        {
            anyhow::bail!("could not add the floci_hll_merge_partial overload");
        }
        if ffi::duckdb_register_aggregate_function_set(registrar.handle, partial_set.handle)
            != ffi::DuckDBSuccess
        {
            anyhow::bail!("could not register floci_hll_merge_partial");
        }

        // floci_to_json_string needs special NULL handling so a NULL value serializes as the JSON text
        // null; the crate's scalar registration cannot request that, so it is registered here.
        let json_set = OwnedHandle::new(
            ffi::duckdb_create_scalar_function_set(c"floci_to_json_string".as_ptr()),
            ffi::duckdb_destroy_scalar_function_set,
        );
        for parameters in [
            vec![ffi::DUCKDB_TYPE_DUCKDB_TYPE_ANY],
            vec![
                ffi::DUCKDB_TYPE_DUCKDB_TYPE_ANY,
                ffi::DUCKDB_TYPE_DUCKDB_TYPE_BOOLEAN,
            ],
        ] {
            let function = OwnedHandle::new(
                json_scalar_function(&parameters)?,
                ffi::duckdb_destroy_scalar_function,
            );
            if ffi::duckdb_add_scalar_function_to_set(json_set.handle, function.handle)
                != ffi::DuckDBSuccess
            {
                anyhow::bail!("could not add a floci_to_json_string overload");
            }
        }
        if ffi::duckdb_register_scalar_function_set(registrar.handle, json_set.handle)
            != ffi::DuckDBSuccess
        {
            anyhow::bail!("could not register floci_to_json_string");
        }
    }
    Ok(())
}

/// Prefix of the aliases of `TIMESTAMP WITH TIME ZONE` that carry a time zone in their name.
const ZONED_TIMESTAMP_PREFIX: &str = "tstz_";

/// The most aliases one request can name and still get a cast between every two of them. The
/// casts grow with the square of the aliases (1000 names took 21 s in a debug build), and any word
/// of the right shape in the SQL counts as a name, so past this number only the casts to and from
/// the base type are registered.
const ZONED_TIMESTAMP_MAX_PAIRED: usize = 32;

/// The most aliases one request can name at all. Every name costs a type and two casts in the
/// catalog before the SQL runs, and a request body has room for far more words of the right shape
/// than a query has zones, so a request past this number is refused.
const ZONED_TIMESTAMP_MAX_TYPES: usize = 1000;

/// Names the alias of `TIMESTAMP WITH TIME ZONE` that stands for values shown in `zone`.
///
/// DuckDB prints a type alias unquoted and parses it back in places (ORDER BY does), so the alias
/// has to be a plain identifier. ASCII letters and digits are kept as they are, case included, and
/// every other byte becomes an escape that starts with an underscore: `_` is `__`, `/` is `_s`,
/// `-` is `_m`, `+` is `_p`, `:` is `_c`, and any other byte is `_x` followed by two lowercase hex
/// digits. `Asia/Tokyo` is `tstz_Asia_sTokyo` and `+05:45` is `tstz__p05_c45`. The encoding is
/// reversed by [`zoned_timestamp_zone`].
fn zoned_timestamp_alias(zone: &str) -> String {
    let mut alias = String::with_capacity(ZONED_TIMESTAMP_PREFIX.len() + zone.len() + 8);
    alias.push_str(ZONED_TIMESTAMP_PREFIX);
    for byte in zone.bytes() {
        match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' => alias.push(byte as char),
            b'_' => alias.push_str("__"),
            b'/' => alias.push_str("_s"),
            b'-' => alias.push_str("_m"),
            b'+' => alias.push_str("_p"),
            b':' => alias.push_str("_c"),
            other => alias.push_str(&format!("_x{other:02x}")),
        }
    }
    alias
}

/// Recovers the zone from a name produced by [`zoned_timestamp_alias`]; `None` for any other name.
/// DuckDB matches type names without regard to case, so the prefix, the escape letters and the hex
/// digits are accepted in either case. The letters of the zone itself are returned as written. A
/// hex escape of a character that has a spelling of its own is refused, so a name that decodes
/// encodes back to itself, case aside.
fn zoned_timestamp_zone(alias: &str) -> Option<String> {
    let prefix = alias.get(..ZONED_TIMESTAMP_PREFIX.len())?;
    if !prefix.eq_ignore_ascii_case(ZONED_TIMESTAMP_PREFIX) {
        return None;
    }
    let mut encoded = alias[ZONED_TIMESTAMP_PREFIX.len()..].bytes();
    let mut zone = Vec::new();
    while let Some(byte) = encoded.next() {
        if byte != b'_' {
            if !byte.is_ascii_alphanumeric() {
                return None;
            }
            zone.push(byte);
            continue;
        }
        zone.push(match encoded.next()?.to_ascii_lowercase() {
            b'_' => b'_',
            b's' => b'/',
            b'm' => b'-',
            b'p' => b'+',
            b'c' => b':',
            b'x' => {
                let digits = [encoded.next()?, encoded.next()?];
                if !digits.iter().all(u8::is_ascii_hexdigit) {
                    return None;
                }
                let byte = u8::from_str_radix(std::str::from_utf8(&digits).ok()?, 16).ok()?;
                if byte.is_ascii_alphanumeric() || b"_/-+:".contains(&byte) {
                    return None;
                }
                byte
            }
            _ => return None,
        });
    }
    if zone.is_empty() {
        return None;
    }
    String::from_utf8(zone).ok()
}

/// Finds the zoned timestamp aliases that `statements` name, in the canonical spelling of
/// [`zoned_timestamp_alias`] and without repeats (a name that differs only in case is a repeat).
/// Every identifier-shaped word is looked at, wherever it stands, so a name inside a string
/// literal or a comment counts too; the cost of that is one unused type. A statement without the
/// prefix names none, as is the case for most requests, so that is settled before the statement is
/// split into words.
fn zoned_timestamp_aliases_in(statements: &[&str]) -> Vec<String> {
    let mut aliases: Vec<String> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    // The prefix ends in an underscore: only the letters before one are compared.
    let stem = ZONED_TIMESTAMP_PREFIX.trim_end_matches('_').as_bytes();
    for statement in statements {
        let bytes = statement.as_bytes();
        let Some(first) = bytes.iter().enumerate().position(|(at, &byte)| {
            byte == b'_'
                && at >= stem.len()
                && bytes[at - stem.len()..at].eq_ignore_ascii_case(stem)
        }) else {
            continue;
        };
        // No word before the first prefix is an alias, so the words are read from the start of
        // the one that holds it. That start is an ASCII byte, so the slice is on a boundary.
        let start = bytes[..first]
            .iter()
            .rposition(|byte| !(byte.is_ascii_alphanumeric() || *byte == b'_'))
            .map_or(0, |at| at + 1);
        let words = statement[start..]
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .filter(|word| word.len() > ZONED_TIMESTAMP_PREFIX.len());
        for word in words {
            let Some(zone) = zoned_timestamp_zone(word) else {
                continue;
            };
            let alias = zoned_timestamp_alias(&zone);
            if seen.insert(alias.to_ascii_lowercase()) {
                aliases.push(alias);
            }
        }
    }
    aliases
}

/// Casts between `TIMESTAMP WITH TIME ZONE` and one of its aliases: both hold the same instant, so
/// the values and their validity are copied as they are.
unsafe extern "C" fn zoned_timestamp_copy_cast(
    _info: duckdb::ffi::duckdb_function_info,
    count: duckdb::ffi::idx_t,
    input: duckdb::ffi::duckdb_vector,
    output: duckdb::ffi::duckdb_vector,
) -> bool {
    use duckdb::ffi;

    let count = count as usize;
    let words = count.div_ceil(64);
    // SAFETY: DuckDB calls a cast registered through the C API with the input flattened
    // (`CAPICastFunction` in its `cast_function-c.cpp`) and with a result vector that has room for
    // `count` values. Each then holds `count` 64-bit values, and a validity mask that is present
    // holds a bit for each of them, in 64-bit words. A flat input without a mask has no NULL. The
    // output's mask is then not taken to be absent or all valid: if it has one, as a vector that
    // is used again may, every row in it is set valid.
    unsafe {
        let source = ffi::duckdb_vector_get_data(input).cast::<i64>();
        let target = ffi::duckdb_vector_get_data(output).cast::<i64>();
        std::ptr::copy_nonoverlapping(source, target, count);
        let validity = ffi::duckdb_vector_get_validity(input);
        if validity.is_null() {
            let target = ffi::duckdb_vector_get_validity(output);
            if !target.is_null() {
                std::slice::from_raw_parts_mut(target, words).fill(u64::MAX);
            }
        } else {
            ffi::duckdb_vector_ensure_validity_writable(output);
            let target = ffi::duckdb_vector_get_validity(output);
            std::ptr::copy_nonoverlapping(validity, target, words);
        }
    }
    true
}

unsafe fn register_zoned_timestamp_cast(
    connection: duckdb::ffi::duckdb_connection,
    source: duckdb::ffi::duckdb_logical_type,
    target: duckdb::ffi::duckdb_logical_type,
    implicit_cast_cost: Option<i64>,
) -> bool {
    use duckdb::ffi;

    unsafe {
        let cast = OwnedHandle::new(
            ffi::duckdb_create_cast_function(),
            ffi::duckdb_destroy_cast_function,
        );
        ffi::duckdb_cast_function_set_source_type(cast.handle, source);
        ffi::duckdb_cast_function_set_target_type(cast.handle, target);
        if let Some(cost) = implicit_cast_cost {
            ffi::duckdb_cast_function_set_implicit_cast_cost(cast.handle, cost);
        }
        ffi::duckdb_cast_function_set_function(cast.handle, Some(zoned_timestamp_copy_cast));
        ffi::duckdb_register_cast_function(connection, cast.handle) == ffi::DuckDBSuccess
    }
}

/// Registers the zoned timestamp `aliases` a request names, so a query can keep the zone a value
/// is shown in as part of its type: `CAST(ts AS tstz_Asia_sTokyo)` holds the same instant, and
/// `typeof` and `DESCRIBE` report `tstz_Asia_sTokyo` for it through CTEs, subqueries, aggregates,
/// set operations and ordering. The alias has to come from the C API: `CREATE TYPE ... AS TIMESTAMP
/// WITH TIME ZONE` resolves to the base type and the name is lost.
///
/// An alias casts to the base type implicitly, which is what lets every function that takes a
/// `TIMESTAMP WITH TIME ZONE` accept it, and the base type casts to an alias only when asked to.
/// Where an alias meets another type (a comparison, a join key, a set operation, COALESCE), DuckDB
/// prefers the aliased type and casts the other side to it: the base type through the cast
/// registered here, and another alias through the cast every pair gets, as long as the request
/// names no more than [`ZONED_TIMESTAMP_MAX_PAIRED`].
///
/// DuckDB resolves a few casts without looking at registered ones, and those fail for an alias
/// with "Unimplemented type for cast": the left side of `IN`/`ANY`/`ALL` over a subquery of another
/// type, the bounds of a `RANGE` window frame ordered by an alias, and a `lag`/`lead` default of
/// another type. The casts ICU registers for the base type (to `DATE`, and the ones that read the
/// session time zone) are not found for an alias either.
///
/// The aliases are taken from the SQL and not registered for every zone up front for two reasons:
/// a cast for every pair of some 750 zone names is out of reach, and a request that names no alias
/// pays nothing. A database lives for one request, so its statements name every alias it can use.
fn register_zoned_timestamp_types(
    database: duckdb::ffi::duckdb_database,
    aliases: &[String],
) -> anyhow::Result<()> {
    use duckdb::ffi;

    unsafe {
        let mut registrar: ffi::duckdb_connection = std::ptr::null_mut();
        if ffi::duckdb_connect(database, &mut registrar) != ffi::DuckDBSuccess {
            anyhow::bail!("could not open a connection to register the zoned timestamp types");
        }
        let registrar = OwnedHandle::new(registrar, ffi::duckdb_disconnect);
        let base = OwnedHandle::new(
            ffi::duckdb_create_logical_type(ffi::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_TZ),
            ffi::duckdb_destroy_logical_type,
        );
        let mut zoned = Vec::with_capacity(aliases.len());
        for alias in aliases {
            let name = std::ffi::CString::new(alias.as_str())?;
            let logical_type = OwnedHandle::new(
                ffi::duckdb_create_logical_type(ffi::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_TZ),
                ffi::duckdb_destroy_logical_type,
            );
            ffi::duckdb_logical_type_set_alias(logical_type.handle, name.as_ptr());
            if ffi::duckdb_register_logical_type(
                registrar.handle,
                logical_type.handle,
                std::ptr::null_mut(),
            ) != ffi::DuckDBSuccess
            {
                anyhow::bail!("could not register the zoned timestamp type {alias}");
            }
            zoned.push(logical_type);
        }
        for (index, logical_type) in zoned.iter().enumerate() {
            let mut registered = register_zoned_timestamp_cast(
                registrar.handle,
                logical_type.handle,
                base.handle,
                Some(1),
            ) && register_zoned_timestamp_cast(
                registrar.handle,
                base.handle,
                logical_type.handle,
                None,
            );
            if zoned.len() <= ZONED_TIMESTAMP_MAX_PAIRED {
                for (other_index, other) in zoned.iter().enumerate() {
                    if other_index != index {
                        registered &= register_zoned_timestamp_cast(
                            registrar.handle,
                            logical_type.handle,
                            other.handle,
                            None,
                        );
                    }
                }
            }
            if !registered {
                anyhow::bail!(
                    "could not register the casts of the zoned timestamp type {}",
                    aliases[index]
                );
            }
        }
    }
    Ok(())
}

unsafe fn json_scalar_function(
    parameters: &[duckdb::ffi::duckdb_type],
) -> anyhow::Result<duckdb::ffi::duckdb_scalar_function> {
    use duckdb::ffi;

    let function = unsafe { ffi::duckdb_create_scalar_function() };
    unsafe {
        ffi::duckdb_scalar_function_set_name(function, c"floci_to_json_string".as_ptr());
        for parameter in parameters {
            let mut logical_type = ffi::duckdb_create_logical_type(*parameter);
            ffi::duckdb_scalar_function_add_parameter(function, logical_type);
            ffi::duckdb_destroy_logical_type(&mut logical_type);
        }
        let mut return_type = ffi::duckdb_create_logical_type(ffi::DUCKDB_TYPE_DUCKDB_TYPE_VARCHAR);
        ffi::duckdb_scalar_function_set_return_type(function, return_type);
        ffi::duckdb_destroy_logical_type(&mut return_type);
        ffi::duckdb_scalar_function_set_function(function, Some(floci_to_json_string));
        ffi::duckdb_scalar_function_set_special_handling(function);
    }
    Ok(function)
}

unsafe fn hll_aggregate_function(
    name: &std::ffi::CStr,
    parameters: &[duckdb::ffi::duckdb_type],
    returns: duckdb::ffi::duckdb_type,
    update: duckdb::ffi::duckdb_aggregate_update_t,
    finalize: duckdb::ffi::duckdb_aggregate_finalize_t,
) -> duckdb::ffi::duckdb_aggregate_function {
    use duckdb::ffi;

    unsafe {
        let function = ffi::duckdb_create_aggregate_function();
        ffi::duckdb_aggregate_function_set_name(function, name.as_ptr());
        for parameter in parameters {
            let mut logical_type = ffi::duckdb_create_logical_type(*parameter);
            ffi::duckdb_aggregate_function_add_parameter(function, logical_type);
            ffi::duckdb_destroy_logical_type(&mut logical_type);
        }
        let mut return_type = ffi::duckdb_create_logical_type(returns);
        ffi::duckdb_aggregate_function_set_return_type(function, return_type);
        ffi::duckdb_destroy_logical_type(&mut return_type);
        ffi::duckdb_aggregate_function_set_functions(
            function,
            Some(hll_state_size),
            Some(hll_state_init),
            update,
            Some(hll_combine),
            finalize,
        );
        ffi::duckdb_aggregate_function_set_destructor(function, Some(hll_state_destroy));
        function
    }
}

struct FlociHllExtract;

impl VScalar for FlociHllExtract {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let input_vector = input.flat_vector(0);
        let values =
            unsafe { input_vector.as_slice_with_len::<duckdb::ffi::duckdb_string_t>(input.len()) };
        let output = output.flat_vector();
        for (index, value) in values.iter().enumerate() {
            if input_vector.row_is_null(index as u64) {
                unsafe { *output.as_mut_ptr::<i64>().add(index) = 0 };
                continue;
            }
            let mut value = *value;
            let sketch = parse_hll(DuckString::new(&mut value).as_bytes())?;
            unsafe { *output.as_mut_ptr::<i64>().add(index) = sketch.result()? };
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        vec![ScalarFunctionSignature::exact(
            vec![LogicalTypeId::Blob.into()],
            LogicalTypeId::Bigint.into(),
        )]
    }
}

/// BigQuery's HLL++ sketches keep the sparse precision five bits wider than the normal one, but
/// the serialized proto caps it at 25 ("Accepted values are in the range [p, 25]"). Asking the
/// sketch library for the default `normal + 5` therefore fails for BigQuery's precisions 21-24,
/// so the sparse precision is clamped to the maximum instead.
fn hll_sparse_precision(normal_precision: i32) -> i32 {
    (normal_precision + HyperLogLogPlusPlus::DEFAULT_SPARSE_PRECISION_DELTA)
        .min(HyperLogLogPlusPlus::MAXIMUM_SPARSE_PRECISION)
}

fn parse_hll(bytes: &[u8]) -> Result<HyperLogLogPlusPlus, Box<dyn std::error::Error>> {
    Ok(HyperLogLogPlusPlus::from_bytes(bytes)?)
}

struct IpToString;

impl VScalar for IpToString {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let len = input.len();
        let vector = input.flat_vector(0);
        let values = unsafe { vector.as_slice_with_len::<duckdb::ffi::duckdb_string_t>(len) };
        let mut output = output.flat_vector();
        for (index, value) in values.iter().enumerate() {
            if vector.row_is_null(index as u64) {
                output.set_null(index);
                continue;
            }
            let mut value = *value;
            let bytes = DuckString::new(&mut value).as_bytes();
            let address = match bytes.len() {
                4 => IpAddr::V4(Ipv4Addr::from(<[u8; 4]>::try_from(bytes)?)),
                16 => IpAddr::V6(Ipv6Addr::from(<[u8; 16]>::try_from(bytes)?)),
                _ => {
                    return Err(format!(
                        "NET.IP_TO_STRING() encountered an invalid IP address. Expected 4 (for IPv4) or 16 (for IPv6) bytes but got {}",
                        bytes.len()
                    )
                    .into());
                }
            };
            output.insert(index, address.to_string().as_str());
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        vec![ScalarFunctionSignature::exact(
            vec![LogicalTypeId::Blob.into()],
            LogicalTypeId::Varchar.into(),
        )]
    }
}

struct IpFromString;

impl VScalar for IpFromString {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let input_len = input.len();
        let input_vector = input.flat_vector(0);
        let input_values =
            unsafe { input_vector.as_slice_with_len::<duckdb::ffi::duckdb_string_t>(input_len) };
        let mut output_vector = output.flat_vector();

        for (index, input_value) in input_values.iter().enumerate() {
            if input_vector.row_is_null(index as u64) {
                output_vector.set_null(index);
                continue;
            }

            let mut input_value = *input_value;
            let text = DuckString::new(&mut input_value).as_str().into_owned();
            let address = text.parse::<IpAddr>().map_err(|_| {
                format!("NET.IP_FROM_STRING() encountered an unparseable IP-address: {text}")
            })?;
            match address {
                IpAddr::V4(address) => output_vector.insert(index, address.octets().as_slice()),
                IpAddr::V6(address) => output_vector.insert(index, address.octets().as_slice()),
            }
        }

        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        vec![ScalarFunctionSignature::exact(
            vec![LogicalTypeId::Varchar.into()],
            LogicalTypeId::Blob.into(),
        )]
    }
}

struct SafeIpFromString;

impl VScalar for SafeIpFromString {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let len = input.len();
        let vector = input.flat_vector(0);
        let values = unsafe { vector.as_slice_with_len::<duckdb::ffi::duckdb_string_t>(len) };
        let mut output = output.flat_vector();
        for (index, value) in values.iter().enumerate() {
            if vector.row_is_null(index as u64) {
                output.set_null(index);
                continue;
            }
            let mut value = *value;
            match DuckString::new(&mut value).as_str().parse::<IpAddr>() {
                Ok(IpAddr::V4(address)) => output.insert(index, address.octets().as_slice()),
                Ok(IpAddr::V6(address)) => output.insert(index, address.octets().as_slice()),
                Err(_) => output.set_null(index),
            }
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        vec![ScalarFunctionSignature::exact(
            vec![LogicalTypeId::Varchar.into()],
            LogicalTypeId::Blob.into(),
        )]
    }
}

struct IpTrunc;

impl VScalar for IpTrunc {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let len = input.len();
        let address_vector = input.flat_vector(0);
        let prefix_vector = input.flat_vector(1);
        let addresses =
            unsafe { address_vector.as_slice_with_len::<duckdb::ffi::duckdb_string_t>(len) };
        let prefixes = unsafe { prefix_vector.as_slice_with_len::<i64>(len) };
        let mut output = output.flat_vector();
        for (index, address) in addresses.iter().enumerate() {
            if address_vector.row_is_null(index as u64) || prefix_vector.row_is_null(index as u64) {
                output.set_null(index);
                continue;
            }
            let mut address = *address;
            let mut bytes = DuckString::new(&mut address).as_bytes().to_vec();
            let prefix = prefixes[index];
            let maximum_bits = match bytes.len() {
                4 => 32,
                16 => 128,
                length => {
                    return Err(format!(
                        "The first argument of NET.IP_TRUNC() must have length 4 (for IPv4) or 16 (for IPv6); got {length}"
                    )
                    .into());
                }
            };
            if prefix < 0 || prefix > maximum_bits {
                return Err(format!(
                    "The second argument of NET.IP_TRUNC() must be between 0 and 8 * LENGTH(first argument); got {prefix}"
                )
                .into());
            }
            let full_bytes = (prefix / 8) as usize;
            let remaining_bits = (prefix % 8) as u8;
            if remaining_bits != 0 && full_bytes < bytes.len() {
                bytes[full_bytes] &= u8::MAX << (8 - remaining_bits);
            }
            for byte in bytes
                .iter_mut()
                .skip(full_bytes + usize::from(remaining_bits != 0))
            {
                *byte = 0;
            }
            output.insert(index, &bytes);
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        vec![ScalarFunctionSignature::exact(
            vec![LogicalTypeId::Blob.into(), LogicalTypeId::Bigint.into()],
            LogicalTypeId::Blob.into(),
        )]
    }
}

struct FarmFingerprint;

impl VScalar for FarmFingerprint {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let input_len = input.len();
        let input_vector = input.flat_vector(0);
        let input_values =
            unsafe { input_vector.as_slice_with_len::<duckdb::ffi::duckdb_string_t>(input_len) };
        let mut output_vector = output.flat_vector();

        for (index, input_value) in input_values.iter().enumerate() {
            if input_vector.row_is_null(index as u64) {
                output_vector.set_null(index);
                continue;
            }

            let mut input_value = *input_value;
            let value = DuckString::new(&mut input_value).as_bytes();
            unsafe {
                *output_vector.as_mut_ptr::<i64>().add(index) =
                    farmhash2::fingerprint64(value) as i64;
            }
        }

        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        vec![
            ScalarFunctionSignature::exact(
                vec![LogicalTypeId::Varchar.into()],
                LogicalTypeId::Bigint.into(),
            ),
            ScalarFunctionSignature::exact(
                vec![LogicalTypeId::Blob.into()],
                LogicalTypeId::Bigint.into(),
            ),
        ]
    }
}

/// `floci_to_json_string(value[, pretty_print])`, registered with special NULL handling so a NULL
/// *value* can still serialize as the JSON text `null`: with DuckDB's default handling the function
/// is not called for a NULL row at all, which would make `TO_JSON_STRING(NULL)` SQL NULL.
unsafe extern "C" fn floci_to_json_string(
    info: duckdb::ffi::duckdb_function_info,
    input: duckdb::ffi::duckdb_data_chunk,
    output: duckdb::ffi::duckdb_vector,
) {
    use duckdb::ffi;

    let rows = unsafe { ffi::duckdb_data_chunk_get_size(input) } as usize;
    let values = unsafe { ffi::duckdb_data_chunk_get_vector(input, 0) };
    let pretty = (unsafe { ffi::duckdb_data_chunk_get_column_count(input) } == 2)
        .then(|| unsafe { ffi::duckdb_data_chunk_get_vector(input, 1) });
    let mut values_type = unsafe { ffi::duckdb_vector_get_column_type(values) };

    for index in 0..rows {
        // A NULL pretty_print makes the whole call NULL, as in BigQuery.
        if pretty.is_some_and(|vector| raw_vector_is_null(vector, index)) {
            unsafe { json_write_null(output, index) };
            continue;
        }
        if raw_vector_is_null(values, index) {
            unsafe { json_write_text(output, index, "null") };
            continue;
        }
        let value = match raw_vector_to_json(values, values_type, index) {
            Ok(value) => value,
            Err(error) => {
                unsafe { set_json_error(info, &error.to_string()) };
                unsafe { json_write_null(output, index) };
                continue;
            }
        };
        let pretty = pretty
            .map(|vector| unsafe { raw_vector_value::<bool>(vector, index) })
            .unwrap_or(false);
        let json = if pretty {
            serde_json::to_string_pretty(&value)
        } else {
            serde_json::to_string(&value)
        };
        match json {
            Ok(text) => unsafe { json_write_text(output, index, &text) },
            Err(error) => {
                unsafe { set_json_error(info, &error.to_string()) };
                unsafe { json_write_null(output, index) };
            }
        }
    }
    unsafe { ffi::duckdb_destroy_logical_type(&mut values_type) };
}

unsafe fn set_json_error(info: duckdb::ffi::duckdb_function_info, message: &str) {
    if let Ok(text) = std::ffi::CString::new(message) {
        unsafe { duckdb::ffi::duckdb_scalar_function_set_error(info, text.as_ptr()) };
    }
}

unsafe fn json_write_text(vector: duckdb::ffi::duckdb_vector, index: usize, text: &str) {
    unsafe { hll_write_blob(vector, index, text.as_bytes()) };
}

unsafe fn json_write_null(vector: duckdb::ffi::duckdb_vector, index: usize) {
    unsafe { hll_write_null(vector, index) };
}

fn raw_vector_is_null(vector: duckdb::ffi::duckdb_vector, index: usize) -> bool {
    unsafe {
        let validity = duckdb::ffi::duckdb_vector_get_validity(vector);
        !validity.is_null() && !duckdb::ffi::duckdb_validity_row_is_valid(validity, index as u64)
    }
}

unsafe fn raw_vector_value<T: Copy>(vector: duckdb::ffi::duckdb_vector, index: usize) -> T {
    unsafe { *(duckdb::ffi::duckdb_vector_get_data(vector) as *const T).add(index) }
}

fn raw_vector_to_json(
    vector: duckdb::ffi::duckdb_vector,
    logical_type: duckdb::ffi::duckdb_logical_type,
    index: usize,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    use duckdb::ffi;

    if raw_vector_is_null(vector, index) {
        return Ok(serde_json::Value::Null);
    }

    let type_id = LogicalTypeId::from(unsafe { ffi::duckdb_get_type_id(logical_type) });
    match type_id {
        LogicalTypeId::Boolean => Ok(serde_json::Value::Bool(unsafe {
            raw_vector_value::<bool>(vector, index)
        })),
        LogicalTypeId::Tinyint => Ok(unsafe { raw_vector_value::<i8>(vector, index) }.into()),
        LogicalTypeId::Smallint => Ok(unsafe { raw_vector_value::<i16>(vector, index) }.into()),
        LogicalTypeId::Integer => Ok(unsafe { raw_vector_value::<i32>(vector, index) }.into()),
        LogicalTypeId::Bigint => {
            let value = unsafe { raw_vector_value::<i64>(vector, index) };
            Ok(json_int64(value))
        }
        LogicalTypeId::UTinyint => Ok(unsafe { raw_vector_value::<u8>(vector, index) }.into()),
        LogicalTypeId::USmallint => Ok(unsafe { raw_vector_value::<u16>(vector, index) }.into()),
        LogicalTypeId::UInteger => Ok(unsafe { raw_vector_value::<u32>(vector, index) }.into()),
        LogicalTypeId::UBigint => {
            let value = unsafe { raw_vector_value::<u64>(vector, index) };
            Ok(if value <= 9_007_199_254_740_992 {
                value.into()
            } else {
                serde_json::Value::String(value.to_string())
            })
        }
        LogicalTypeId::Date => {
            let date = unsafe { raw_vector_value::<ffi::duckdb_date>(vector, index) };
            let parts = unsafe { ffi::duckdb_from_date(date) };
            Ok(serde_json::Value::String(format!(
                "{:04}-{:02}-{:02}",
                parts.year, parts.month, parts.day
            )))
        }
        LogicalTypeId::Time => {
            let time = unsafe { raw_vector_value::<ffi::duckdb_time>(vector, index) };
            let parts = unsafe { ffi::duckdb_from_time(time) };
            Ok(serde_json::Value::String(format_time(parts)))
        }
        LogicalTypeId::TimeTZ => {
            let time = unsafe { raw_vector_value::<ffi::duckdb_time_tz>(vector, index) };
            let parts = unsafe { ffi::duckdb_from_time_tz(time) };
            Ok(serde_json::Value::String(format_time(parts.time)))
        }
        LogicalTypeId::Hugeint => {
            let value = unsafe { raw_vector_value::<ffi::duckdb_hugeint>(vector, index) };
            let value = ((value.upper as i128) << 64) + value.lower as i128;
            Ok(serde_json::Value::String(value.to_string()))
        }
        LogicalTypeId::UHugeint => {
            let value = unsafe { raw_vector_value::<ffi::duckdb_uhugeint>(vector, index) };
            let value = ((value.upper as u128) << 64) | value.lower as u128;
            Ok(serde_json::Value::String(value.to_string()))
        }
        LogicalTypeId::Uuid => {
            let value = unsafe { raw_vector_value::<ffi::duckdb_uhugeint>(vector, index) };
            // DuckDB flips the UUID's most significant bit to preserve UUID ordering in its
            // signed HUGEINT storage. Undo that transformation before formatting the bytes.
            let upper = value.upper ^ (1_u64 << 63);
            let value = ((upper as u128) << 64) | value.lower as u128;
            Ok(serde_json::Value::String(
                uuid::Uuid::from_u128(value).to_string(),
            ))
        }
        LogicalTypeId::Float => {
            float_to_json(unsafe { raw_vector_value::<f32>(vector, index) } as f64)
        }
        LogicalTypeId::Double => float_to_json(unsafe { raw_vector_value::<f64>(vector, index) }),
        LogicalTypeId::Decimal => raw_decimal_to_json(vector, logical_type, index),
        LogicalTypeId::Varchar => {
            let mut value = unsafe { raw_vector_value::<ffi::duckdb_string_t>(vector, index) };
            let value = DuckString::new(&mut value).as_str().into_owned();
            if logical_type_has_alias(logical_type, "JSON") {
                Ok(serde_json::from_str(&value)?)
            } else {
                Ok(serde_json::Value::String(value))
            }
        }
        LogicalTypeId::Blob => {
            let mut value = unsafe { raw_vector_value::<ffi::duckdb_string_t>(vector, index) };
            Ok(base64_value(DuckString::new(&mut value).as_bytes()))
        }
        LogicalTypeId::Timestamp => {
            let timestamp = unsafe { raw_vector_value::<ffi::duckdb_timestamp>(vector, index) };
            Ok(serde_json::Value::String(format_datetime(
                timestamp.micros,
            )?))
        }
        LogicalTypeId::TimestampTZ => {
            let timestamp = unsafe { raw_vector_value::<ffi::duckdb_timestamp>(vector, index) };
            Ok(serde_json::Value::String(format!(
                "{}Z",
                format_datetime(timestamp.micros)?
            )))
        }
        LogicalTypeId::Struct => raw_struct_to_json(vector, logical_type, index),
        LogicalTypeId::List => raw_list_to_json(vector, logical_type, index),
        other => Err(format!("floci_to_json_string does not support {other:?} values").into()),
    }
}

fn logical_type_has_alias(logical_type: duckdb::ffi::duckdb_logical_type, expected: &str) -> bool {
    use duckdb::ffi;

    let alias = unsafe { ffi::duckdb_logical_type_get_alias(logical_type) };
    if alias.is_null() {
        return false;
    }
    let matches = unsafe { CStr::from_ptr(alias) }
        .to_str()
        .is_ok_and(|alias| alias.eq_ignore_ascii_case(expected));
    unsafe { ffi::duckdb_free(alias.cast()) };
    matches
}

fn raw_decimal_to_json(
    vector: duckdb::ffi::duckdb_vector,
    logical_type: duckdb::ffi::duckdb_logical_type,
    index: usize,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    use duckdb::ffi;

    let scale = unsafe { ffi::duckdb_decimal_scale(logical_type) } as usize;
    let internal_type = unsafe { ffi::duckdb_decimal_internal_type(logical_type) };
    let raw = match internal_type {
        ffi::DUCKDB_TYPE_DUCKDB_TYPE_TINYINT => unsafe {
            raw_vector_value::<i8>(vector, index) as i128
        },
        ffi::DUCKDB_TYPE_DUCKDB_TYPE_SMALLINT => unsafe {
            raw_vector_value::<i16>(vector, index) as i128
        },
        ffi::DUCKDB_TYPE_DUCKDB_TYPE_INTEGER => unsafe {
            raw_vector_value::<i32>(vector, index) as i128
        },
        ffi::DUCKDB_TYPE_DUCKDB_TYPE_BIGINT => unsafe {
            raw_vector_value::<i64>(vector, index) as i128
        },
        ffi::DUCKDB_TYPE_DUCKDB_TYPE_HUGEINT => {
            let value = unsafe { raw_vector_value::<ffi::duckdb_hugeint>(vector, index) };
            ((value.upper as i128) << 64) | (value.lower as u128 as i128)
        }
        other => return Err(format!("unsupported DECIMAL internal type {other}").into()),
    };

    let negative = raw < 0;
    let digits = raw.unsigned_abs().to_string();
    let mut number = if scale == 0 {
        digits
    } else if digits.len() <= scale {
        format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
    } else {
        let split = digits.len() - scale;
        format!("{}.{}", &digits[..split], &digits[split..])
    };
    // BigQuery drops the trailing zeros of the scale: NUMERIC '1.50' serializes as 1.5.
    if number.contains('.') {
        number = number
            .trim_end_matches('0')
            .trim_end_matches('.')
            .to_string();
    }
    let canonical = if negative && number != "0" {
        format!("-{number}")
    } else {
        number
    };
    // BigQuery serializes a NUMERIC/BIGNUMERIC with a fractional part as a JSON string and an
    // integral one as a JSON number, so `TO_JSON_STRING(NUMERIC '1.5')` is "\"1.5\"" while
    // `TO_JSON_STRING(NUMERIC '1.0')` is `1`. A JSON number cannot hold every integral value
    // exactly either, so an integral one follows the same +-2^53 rule `json_int64` applies to
    // BIGINT: `TO_JSON_STRING(NUMERIC '9007199254740993')` is "\"9007199254740993\"".
    if canonical.contains('.') {
        Ok(serde_json::Value::String(canonical))
    } else {
        Ok(canonical
            .parse::<i64>()
            .map_or_else(|_| serde_json::Value::String(canonical), json_int64))
    }
}

fn float_to_json(value: f64) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    if value.is_nan() {
        return Ok(serde_json::Value::String("NaN".into()));
    }
    if value == f64::INFINITY {
        return Ok(serde_json::Value::String("Infinity".into()));
    }
    if value == f64::NEG_INFINITY {
        return Ok(serde_json::Value::String("-Infinity".into()));
    }
    serde_json::Number::from_f64(value)
        .map(serde_json::Value::Number)
        .ok_or_else(|| "floci_to_json_string cannot encode this floating-point value".into())
}

fn json_int64(value: i64) -> serde_json::Value {
    if (-9_007_199_254_740_992..=9_007_199_254_740_992).contains(&value) {
        value.into()
    } else {
        serde_json::Value::String(value.to_string())
    }
}

fn format_time(time: duckdb::ffi::duckdb_time_struct) -> String {
    let fraction = format_fractional_micros(time.micros as u32);
    format!("{:02}:{:02}:{:02}{fraction}", time.hour, time.min, time.sec)
}

fn format_fractional_micros(micros: u32) -> String {
    if micros == 0 {
        String::new()
    } else if micros.is_multiple_of(1_000) {
        // BigQuery's canonical temporal JSON representation uses millisecond
        // precision when the remaining three microsecond digits are all zero.
        format!(".{:03}", micros / 1_000)
    } else {
        format!(".{micros:06}")
    }
}

fn format_datetime(micros_since_epoch: i64) -> Result<String, Box<dyn std::error::Error>> {
    let datetime =
        duckdb::arrow::temporal_conversions::timestamp_us_to_datetime(micros_since_epoch)
            .ok_or("TIMESTAMP value is out of range")?;
    let base = datetime.format("%Y-%m-%dT%H:%M:%S").to_string();
    Ok(format!(
        "{base}{}",
        format_fractional_micros(datetime.and_utc().timestamp_subsec_micros())
    ))
}

fn raw_struct_to_json(
    vector: duckdb::ffi::duckdb_vector,
    logical_type: duckdb::ffi::duckdb_logical_type,
    index: usize,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    use duckdb::ffi;

    let child_count = unsafe { ffi::duckdb_struct_type_child_count(logical_type) as usize };
    let mut value = serde_json::Map::with_capacity(child_count);
    for child_index in 0..child_count {
        let name_ptr =
            unsafe { ffi::duckdb_struct_type_child_name(logical_type, child_index as u64) };
        let name = unsafe { CStr::from_ptr(name_ptr) }.to_str()?.to_owned();
        unsafe {
            ffi::duckdb_free(name_ptr.cast());
        }

        let mut child_type =
            unsafe { ffi::duckdb_struct_type_child_type(logical_type, child_index as u64) };
        let child_vector =
            unsafe { ffi::duckdb_struct_vector_get_child(vector, child_index as u64) };
        let child_value = raw_vector_to_json(child_vector, child_type, index);
        unsafe {
            ffi::duckdb_destroy_logical_type(&mut child_type);
        }
        value.insert(name, child_value?);
    }

    Ok(serde_json::Value::Object(value))
}

fn raw_list_to_json(
    vector: duckdb::ffi::duckdb_vector,
    logical_type: duckdb::ffi::duckdb_logical_type,
    index: usize,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    use duckdb::ffi;

    let entry = unsafe { raw_vector_value::<ffi::duckdb_list_entry>(vector, index) };
    let child_vector = unsafe { ffi::duckdb_list_vector_get_child(vector) };
    let mut child_type = unsafe { ffi::duckdb_list_type_child_type(logical_type) };
    let mut values = Vec::with_capacity(entry.length as usize);
    let result: Result<(), Box<dyn std::error::Error>> = (|| {
        for child_index in entry.offset..entry.offset + entry.length {
            values.push(raw_vector_to_json(
                child_vector,
                child_type,
                child_index as usize,
            )?);
        }
        Ok(())
    })();
    unsafe {
        ffi::duckdb_destroy_logical_type(&mut child_type);
    }
    result?;

    Ok(serde_json::Value::Array(values))
}

fn escape_sql(s: &str) -> String {
    s.replace('\'', "''")
}

fn apply_variables(sql: &str, variables: &std::collections::HashMap<String, String>) -> String {
    let mut result = sql.to_string();
    for (key, value) in variables {
        result = result.replace(&format!("{{{{{}}}}}", key), value);
    }
    result
}

/// A per-request DuckDB database with the crate's connection on it. The database is opened through
/// the C API because the HLL aggregates are registered on it: registration lives in the database
/// catalog, and the crate keeps its connection handle private.
struct Database {
    connection: Connection,
    // Declared after `connection` so the fields drop in order: the connection is disconnected
    // before the database is closed. Also the handle the zoned timestamp types are registered on.
    database: RawDatabase,
}

impl Database {
    /// A session on this database for a request's statements; it must be dropped first.
    fn session(&self) -> anyhow::Result<Session> {
        Session::connect(self.database.0)
    }
}

struct RawDatabase(duckdb::ffi::duckdb_database);

impl Drop for RawDatabase {
    fn drop(&mut self) {
        unsafe { duckdb::ffi::duckdb_close(&mut self.0) };
    }
}

impl Database {
    /// Registers the zoned timestamp types that the request's `statements` name. Call it with all
    /// of them before the first one runs: see [`register_zoned_timestamp_types`].
    fn register_zoned_timestamps(&self, statements: &[&str]) -> anyhow::Result<()> {
        let aliases = zoned_timestamp_aliases_in(statements);
        if aliases.is_empty() {
            return Ok(());
        }
        if aliases.len() > ZONED_TIMESTAMP_MAX_TYPES {
            anyhow::bail!(
                "the request names {} zoned timestamp types (tstz_...), more than the {} one request can use",
                aliases.len(),
                ZONED_TIMESTAMP_MAX_TYPES
            );
        }
        // DuckDB loads ICU by itself when a query needs it for a TIMESTAMP WITH TIME ZONE, but not
        // for an alias of it: `alias + INTERVAL` would find no function instead. A word in the SQL
        // can look like an alias without being one, so a failure to load is not the request's.
        if let Err(error) = self.connection.execute_batch("LOAD icu;") {
            warn!(
                "Could not load ICU for the zoned timestamp types: {}",
                error
            );
        }
        if aliases.len() > ZONED_TIMESTAMP_MAX_PAIRED {
            warn!(
                "The request names {} zoned timestamp types, more than {}: casts between two of them are not registered",
                aliases.len(),
                ZONED_TIMESTAMP_MAX_PAIRED
            );
        }
        register_zoned_timestamp_types(self.database.0, &aliases)
    }
}

impl std::ops::Deref for Database {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        &self.connection
    }
}

fn open_conn() -> anyhow::Result<Database> {
    let database = open_database()?;
    let conn = Database {
        connection: unsafe { Connection::open_from_raw(database) }?,
        database: RawDatabase(database),
    };
    register_sidecar_functions(database)?;
    // BigQuery's JSON_EXTRACT_ARRAY returns an unnestable array of JSON values.
    // DuckDB's equivalent returns one JSON value, so cast it to JSON[] for
    // compatibility with queries that immediately UNNEST the result.
    conn.execute_batch(
        "CREATE MACRO json_extract_array(input_json, json_path := '$') AS (
            cast_to_type(
              list_transform(json_extract(input_json, json_path)::JSON[], lambda value: CAST(value AS VARCHAR)),
              [input_json][1:0]
            )
        );",
    )?;
    conn.register_scalar_function::<IpToString>("ip_to_string")?;
    conn.register_scalar_function::<IpFromString>("ip_from_string")?;
    conn.register_scalar_function::<SafeIpFromString>("safe_ip_from_string")?;
    conn.register_scalar_function::<IpTrunc>("ip_trunc")?;
    conn.register_scalar_function::<FarmFingerprint>("farm_fingerprint")?;
    conn.register_scalar_function::<FlociByteLength>("floci_byte_length")?;
    conn.register_scalar_function::<FlociLength>("floci_length")?;
    conn.register_scalar_function::<BlobShiftLeft>("<<")?;
    conn.register_scalar_function::<BlobBitAnd>("&")?;
    conn.register_scalar_function::<BlobBitCount>("bit_count")?;
    conn.register_scalar_function::<BlobRepeat>("repeat")?;
    conn.register_scalar_function::<BlobConcat>("concat")?;
    conn.register_scalar_function::<FlociHllExtract>("floci_hll_extract")?;
    if let Ok(ext_dir) = env::var("FLOCI_DUCK_EXT_DIR") {
        info!("Setting extension directory to: {}", ext_dir);
        conn.execute_batch(&format!(
            "SET extension_directory = '{}';",
            escape_sql(&ext_dir)
        ))?;
    }
    Ok(conn)
}

/// Opens an in-memory database that cannot store a secret on disk. A persistent secret outlives
/// the request that creates it and would apply to every later request; with persistent secrets off,
/// the secret manager also never reads the secret directory, which the lockdown would deny.
fn open_database() -> anyhow::Result<duckdb::ffi::duckdb_database> {
    open_database_with(&[])
}

/// Opens an in-memory database as `open_database` does, with `settings` applied when it opens.
fn open_database_with(settings: &[(&CStr, &CStr)]) -> anyhow::Result<duckdb::ffi::duckdb_database> {
    use duckdb::ffi;

    // SAFETY: the configuration is created here, owned by `OwnedHandle` and destroyed once when it
    // drops; every name and value passed to DuckDB is a NUL-terminated `CStr` that outlives the
    // call, and the error string DuckDB allocates is read once and freed with `duckdb_free`.
    unsafe {
        let mut config: ffi::duckdb_config = std::ptr::null_mut();
        if ffi::duckdb_create_config(&mut config) != ffi::DuckDBSuccess {
            anyhow::bail!("could not create the DuckDB configuration");
        }
        let config = OwnedHandle::new(config, ffi::duckdb_destroy_config);
        if ffi::duckdb_set_config(
            config.handle,
            c"allow_persistent_secrets".as_ptr(),
            c"false".as_ptr(),
        ) != ffi::DuckDBSuccess
        {
            anyhow::bail!("could not turn off persistent secrets");
        }
        // DuckDB 2.0 refuses the `x -> ...` lambda syntax unless told otherwise. Clients' SQL keeps
        // reading as it did with DuckDB 1.x; floci-duck's own SQL uses `lambda x: ...`.
        if ffi::duckdb_set_config(
            config.handle,
            c"lambda_syntax".as_ptr(),
            c"ENABLE_SINGLE_ARROW".as_ptr(),
        ) != ffi::DuckDBSuccess
        {
            anyhow::bail!("could not keep the single-arrow lambda syntax");
        }
        for (name, value) in settings {
            if ffi::duckdb_set_config(config.handle, name.as_ptr(), value.as_ptr())
                != ffi::DuckDBSuccess
            {
                anyhow::bail!("could not set {}", name.to_string_lossy());
            }
        }
        let mut handle: ffi::duckdb_database = std::ptr::null_mut();
        let mut error: *mut std::ffi::c_char = std::ptr::null_mut();
        if ffi::duckdb_open_ext(std::ptr::null(), &mut handle, config.handle, &mut error)
            != ffi::DuckDBSuccess
        {
            let message = if error.is_null() {
                String::new()
            } else {
                let message = CStr::from_ptr(error).to_string_lossy().into_owned();
                ffi::duckdb_free(error.cast());
                message
            };
            anyhow::bail!("could not open the in-memory DuckDB database: {message}");
        }
        Ok(handle)
    }
}

/// Loads the extensions a query may need once the session is locked down, when nothing can be
/// installed or loaded any more. `icu` holds the time zone functions DuckDB would otherwise load on
/// first use; without a copy on disk (the preflight could not install it) only the queries that
/// call them fail.
fn load_extensions(session: &Session) {
    if let Err(e) = session.execute_batch("LOAD icu;") {
        debug!("icu is not loaded: {}", e);
    }
}

/// Refuses a request whose SQL is more than one statement, before any of it runs. Extracting
/// statements expands a PRAGMA, and IMPORT DATABASE becomes one that reads schema.sql and load.sql
/// from the directory it names, so the count is taken on a database that can reach nothing.
fn check_single_statements(statements: &[&str]) -> anyhow::Result<()> {
    let database = RawDatabase(open_database_with(&[
        (c"enable_external_access", c"false"),
        (c"autoload_known_extensions", c"false"),
        (c"autoinstall_known_extensions", c"false"),
        (c"lock_configuration", c"true"),
    ])?);
    // Declared after `database`, so it disconnects before the database closes.
    let session = Session::connect(database.0)?;
    for sql in statements {
        session.single_statement(sql)?;
    }
    Ok(())
}

/// A request's statements, each counted as one: `sql`, its follow-up and each view its locked
/// setup defines.
fn statements_of<'a>(
    sql: &'a str,
    followup: Option<&'a str>,
    locked_setup: &'a [String],
) -> Vec<&'a str> {
    std::iter::once(sql)
        .chain(followup)
        .chain(locked_setup.iter().map(String::as_str))
        .collect()
}

/// Refuses a `locked_setup_sql` entry that is not a view definition, before any of the request's
/// SQL runs; [`Session::prepare_view`] checks each again as it binds.
fn check_locked_setup(locked_setup: &[String]) -> anyhow::Result<()> {
    if locked_setup.iter().all(|view| defines_view(view)) {
        Ok(())
    } else {
        Err(Refused(LOCKED_SETUP_ONLY_VIEWS.to_string()).into())
    }
}

/// Creates the views of a request's `locked_setup_sql`, in order, once it is locked down: a view
/// binds its query as it is created, so what that reads is read under the request's limits.
fn run_locked_setup(session: &Session, locked_setup: &[String]) -> anyhow::Result<()> {
    if !locked_setup.is_empty() {
        info!(
            "Executing {} locked setup view definitions",
            locked_setup.len()
        );
    }
    for view in locked_setup {
        session.prepare_view(view)?.execute()?;
    }
    Ok(())
}

/// Refuses what a request asks for that needs no database to judge, before any of its SQL runs.
fn check_request(allowed_prefixes: &[String], output_s3_path: Option<&str>) -> anyhow::Result<()> {
    // DuckDB reads an empty entry as the working directory, which opens every relative path.
    if allowed_prefixes
        .iter()
        .any(|prefix| prefix.trim().is_empty())
    {
        return Err(Refused("allowed_prefixes must not hold an empty entry".to_string()).into());
    }
    output_s3_path.map_or(Ok(()), check_output_path)
}

fn check_output_path(output_path: &str) -> anyhow::Result<()> {
    if !output_path.starts_with("s3://") {
        return Err(Refused("output_s3_path must be an s3:// path".to_string()).into());
    }
    Ok(())
}

/// The hosts a locked request may connect to: its S3 endpoint (with the bucket subdomains of
/// virtual-hosted requests) and the hosts of its `http://` and `https://` `allowed_prefixes`.
fn reachable(s3_endpoint: &str, use_ssl: bool, url_style: &str, prefixes: &[String]) -> Allowed {
    let mut allowed = Allowed::default();
    let authority = endpoint_of(s3_endpoint).split('/').next().unwrap_or("");
    let port = if use_ssl { 443 } else { 80 };
    if url_style == "path" {
        allowed.host(authority, port);
    } else {
        allowed.host_and_subdomains(authority, port);
    }
    for prefix in prefixes {
        allowed.url(prefix);
    }
    allowed
}

/// Whether a configuration `setup_sql` locked itself leaves no URL reachable: external access off,
/// and nothing but local paths allowed.
const LOCKED_WITHOUT_URLS: &str = "SELECT NOT current_setting('enable_external_access') \
     AND len(list_filter(current_setting('allowed_directories') || current_setting('allowed_paths'), \
     lambda path: NOT starts_with(path, '/'))) = 0";

/// Confines the request's own SQL once the trusted setup has run: files and URLs only under
/// `s3://` and `allowed_prefixes`, HTTP only to the hosts `reachable` allows, through a proxy (see
/// `egress`), no extension installed or loaded, and no setting changed, so S3 traffic keeps the
/// endpoint and credentials the request was given. The settings are global, and each request has a
/// database of its own. The proxy must outlive the request's statements.
fn lock_down(
    session: &Session,
    allowed_prefixes: &[String],
    reachable: Allowed,
) -> anyhow::Result<Option<Egress>> {
    if session.query_bool("SELECT current_setting('lock_configuration')")? {
        // setup_sql locked the configuration itself, as floci-gcp's does. The proxy cannot be set
        // any more, so the configuration is kept only if it leaves no URL to reach.
        if session.query_bool(LOCKED_WITHOUT_URLS)? {
            return Ok(None);
        }
        return Err(Refused(
            "setup_sql locked the configuration with URLs or external access left open".to_string(),
        )
        .into());
    }
    // Without httpfs nothing makes an HTTP request, and once locked nothing can load it.
    let egress = if session.query_bool(HTTPFS_LOADED)? {
        let egress = Egress::start(reachable)?;
        session.execute_batch(&format!(
            "SET http_proxy = '{}'; SET http_keep_alive = false;",
            egress.address()
        ))?;
        Some(egress)
    } else {
        None
    };
    let directories = std::iter::once("s3://")
        .chain(allowed_prefixes.iter().map(String::as_str))
        .map(|prefix| format!("'{}'", escape_sql(prefix)))
        .collect::<Vec<_>>()
        .join(", ");
    session.execute_batch(&format!(
        "SET allowed_directories = [{directories}];
         SET enable_external_access = false;
         SET lock_configuration = true;"
    ))?;
    Ok(egress)
}

const HTTPFS_LOADED: &str =
    "SELECT count(*) > 0 FROM duckdb_extensions() WHERE extension_name = 'httpfs' AND loaded";

/// The `COPY` that writes the result of `sql` to `output_path` as CSV. `sql` must be one statement
/// and the path an `s3://` one; the query sits on lines of its own, so a trailing line comment
/// cannot reach the `TO` clause, and the caller runs the result only as a single COPY.
fn copy_to_s3(session: &Session, sql: &str, output_path: &str) -> anyhow::Result<String> {
    check_output_path(output_path)?;
    session.single_statement(sql)?;
    Ok(format!(
        "COPY (\n{}\n) TO '{}' (FORMAT CSV, HEADER)",
        sql,
        escape_sql(output_path)
    ))
}

/// Called once at startup to ensure extensions used by queries are installed on disk.
/// Installing them serially avoids concurrent requests racing to auto-install the same extension.
pub fn preflight() -> anyhow::Result<()> {
    info!("Preflight: installing DuckDB extensions...");
    let conn = open_conn()?;
    conn.execute_batch("INSTALL httpfs; INSTALL icu;")?;
    info!("Preflight: DuckDB extensions installed successfully");
    Ok(())
}

/// Loads httpfs and configures S3 credentials on the request's session.
fn setup_s3(
    conn: &Session,
    s3_endpoint: &str,
    s3_region: &str,
    access_key: &str,
    secret_key: &str,
    use_ssl: bool,
    url_style: &str,
) -> anyhow::Result<()> {
    conn.execute_batch("LOAD httpfs;")?;

    let endpoint = endpoint_of(s3_endpoint);

    info!(
        "Configuring S3: endpoint={}, region={}",
        endpoint, s3_region
    );
    conn.execute_batch(&format!(
        "SET s3_endpoint = '{}';
         SET s3_region = '{}';
         SET s3_access_key_id = '{}';
         SET s3_secret_access_key = '{}';
         SET s3_use_ssl = {};
         SET s3_url_style = '{}';",
        escape_sql(endpoint),
        escape_sql(s3_region),
        escape_sql(access_key),
        escape_sql(secret_key),
        use_ssl,
        escape_sql(url_style),
    ))?;

    Ok(())
}

/// The S3 endpoint as DuckDB's `s3_endpoint` setting takes it: no scheme, no trailing slash.
fn endpoint_of(s3_endpoint: &str) -> &str {
    s3_endpoint
        .trim_end_matches('/')
        .trim_start_matches("https://")
        .trim_start_matches("http://")
}

fn resolve_s3_params(
    s3_endpoint: &str,
    s3_region: Option<&str>,
    s3_access_key: Option<&str>,
    s3_secret_key: Option<&str>,
    s3_use_ssl: Option<bool>,
    s3_url_style: Option<&str>,
) -> (String, String, String, bool, String) {
    let region = s3_region
        .map(String::from)
        .or_else(|| env::var("FLOCI_DUCK_S3_REGION").ok())
        .unwrap_or_else(|| "us-east-1".to_string());

    let access_key = s3_access_key
        .map(String::from)
        .or_else(|| env::var("FLOCI_DUCK_S3_ACCESS_KEY").ok())
        .unwrap_or_else(|| "flociadmin".to_string());

    let secret_key = s3_secret_key
        .map(String::from)
        .or_else(|| env::var("FLOCI_DUCK_S3_SECRET_KEY").ok())
        .unwrap_or_else(|| "flociadmin".to_string());

    let use_ssl = s3_use_ssl
        .or_else(|| {
            env::var("FLOCI_DUCK_S3_USE_SSL")
                .ok()
                .and_then(|s| s.parse().ok())
        })
        .unwrap_or_else(|| s3_endpoint.starts_with("https://"));

    let url_style = s3_url_style
        .map(String::from)
        .or_else(|| env::var("FLOCI_DUCK_S3_URL_STYLE").ok())
        .unwrap_or_else(|| "path".to_string());

    (region, access_key, secret_key, use_ssl, url_style)
}

/// Fire-and-forget executor used by Athena/Firehose.
pub fn execute_query(req: ExecuteRequest) -> anyhow::Result<()> {
    check_request(&req.allowed_prefixes, req.output_s3_path.as_deref())?;
    let variables = req.variables.clone().unwrap_or_default();
    let sql = apply_variables(&req.sql, &variables);

    // Refused before setup_sql runs: a request's SQL is one statement, and so is each of its
    // locked setup's, a view definition.
    let locked_setup: Vec<String> = req
        .locked_setup_sql
        .iter()
        .map(|view| apply_variables(view, &variables))
        .collect();
    check_locked_setup(&locked_setup)?;
    check_single_statements(&statements_of(&sql, None, &locked_setup))?;
    let conn = open_conn()?;
    let session = conn.session()?;

    let (region, access_key, secret_key, use_ssl, url_style) = resolve_s3_params(
        &req.s3_endpoint,
        req.s3_region.as_deref(),
        req.s3_access_key.as_deref(),
        req.s3_secret_key.as_deref(),
        req.s3_use_ssl,
        req.s3_url_style.as_deref(),
    );

    setup_s3(
        &session,
        &req.s3_endpoint,
        &region,
        &access_key,
        &secret_key,
        use_ssl,
        &url_style,
    )?;
    load_extensions(&session);

    let setup_sql = req
        .setup_sql
        .as_deref()
        .filter(|setup| !setup.trim().is_empty())
        .map(|setup| apply_variables(setup, &variables));
    let mut scanned = vec![setup_sql.as_deref().unwrap_or_default(), sql.as_str()];
    scanned.extend(locked_setup.iter().map(String::as_str));
    conn.register_zoned_timestamps(&scanned)?;

    if let Some(setup_sql) = &setup_sql {
        info!("Executing setup SQL");
        session.execute_batch(setup_sql)?;
    }

    let reach = reachable(&req.s3_endpoint, use_ssl, &url_style, &req.allowed_prefixes);
    let _egress = lock_down(&session, &req.allowed_prefixes, reach)?;
    run_locked_setup(&session, &locked_setup)?;

    if let Some(output_path) = &req.output_s3_path {
        info!("Athena mode detected. Output path: {}", output_path);
        let copy = copy_to_s3(&session, &sql, output_path)?;
        info!("Executing final SQL: {}", copy);
        session
            .prepare_allowed(&copy, &["COPY".to_string()])?
            .execute()?;
    } else {
        info!("Firehose mode detected. Running raw SQL.");
        info!("Executing final SQL: {}", sql);
        session
            .prepare_allowed(&sql, &req.allowed_statement_types)?
            .execute()?;
    }

    Ok(())
}

/// Result of `/query`: the column names and DuckDB types, plus the rows, and the
/// result of the optional follow-up statement.
pub struct QueryOutput {
    pub columns: Vec<Column>,
    pub rows: Vec<serde_json::Map<String, serde_json::Value>>,
    pub followup: Option<QueryResult>,
    pub arrow: Option<ArrowIpc>,
}

/// Query executor that returns rows as JSON maps, used by S3 Select and BigQuery.
///
/// Uses `query_arrow()` so schema (column names) and data are available together
/// without the borrow conflict that arises when calling `column_names()` on a
/// `Rows`-borrowed statement.
pub fn execute_query_returning(req: QueryRequest) -> anyhow::Result<QueryOutput> {
    check_request(&req.allowed_prefixes, None)?;
    let followup_sql = req
        .followup_sql
        .as_deref()
        .filter(|sql| !sql.trim().is_empty());

    // Refused before setup_sql runs: a request's SQL is one statement, and so is its follow-up.
    // Their types are checked as each runs, since only then do they bind.
    check_locked_setup(&req.locked_setup_sql)?;
    check_single_statements(&statements_of(
        &req.sql,
        followup_sql,
        &req.locked_setup_sql,
    ))?;
    let conn = open_conn()?;
    let session = conn.session()?;

    let (region, access_key, secret_key, use_ssl, url_style) = resolve_s3_params(
        &req.s3_endpoint,
        req.s3_region.as_deref(),
        req.s3_access_key.as_deref(),
        req.s3_secret_key.as_deref(),
        req.s3_use_ssl,
        req.s3_url_style.as_deref(),
    );

    setup_s3(
        &session,
        &req.s3_endpoint,
        &region,
        &access_key,
        &secret_key,
        use_ssl,
        &url_style,
    )?;
    load_extensions(&session);

    let mut scanned = vec![
        req.setup_sql.as_deref().unwrap_or_default(),
        req.sql.as_str(),
        req.followup_sql.as_deref().unwrap_or_default(),
    ];
    scanned.extend(req.locked_setup_sql.iter().map(String::as_str));
    conn.register_zoned_timestamps(&scanned)?;

    if let Some(setup) = &req.setup_sql
        && !setup.trim().is_empty()
    {
        info!("Executing setup SQL");
        session.execute_batch(setup)?;
    }

    let reach = reachable(&req.s3_endpoint, use_ssl, &url_style, &req.allowed_prefixes);
    let _egress = lock_down(&session, &req.allowed_prefixes, reach)?;
    run_locked_setup(&session, &req.locked_setup_sql)?;

    let allowed = &req.allowed_statement_types;
    info!("Executing query SQL: {}", req.sql);
    let (columns, rows, arrow) = if req.arrow_ipc {
        let (columns, arrow) = run_statement_arrow(&session, &req.sql, allowed)?;
        (columns, Vec::new(), Some(arrow))
    } else {
        let (columns, rows) = run_statement(&session, &req.sql, allowed, req.typed_values)?;
        (columns, rows, None)
    };
    info!("Query returned {} rows", rows.len());

    let followup = match followup_sql {
        Some(sql) => {
            info!("Executing follow-up SQL: {}", sql);
            let (columns, rows) = run_statement(&session, sql, allowed, req.typed_values)?;
            Some(QueryResult { columns, rows })
        }
        None => None,
    };

    Ok(QueryOutput {
        columns,
        rows,
        followup,
        arrow,
    })
}

/// Runs one statement of a type `allowed` names and returns its result as Arrow IPC messages
/// instead of JSON rows.
fn run_statement_arrow(
    session: &Session,
    sql: &str,
    allowed: &[String],
) -> anyhow::Result<(Vec<Column>, ArrowIpc)> {
    use arrow_ipc::writer::{
        DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions, write_message,
    };

    let statement = session.prepare_allowed(sql, allowed)?;
    let (schema, batches) = statement.query_arrow()?;
    let columns = with_described_types(session, sql, result_columns(&statement, &schema));

    let generator = IpcDataGenerator::default();
    let options = IpcWriteOptions::default();
    let mut tracker = DictionaryTracker::new(false);
    let mut compression = IpcWriteContext::default();

    let mut schema_bytes = Vec::new();
    let encoded_schema =
        generator.schema_to_bytes_with_dictionary_tracker(&schema, &mut tracker, &options);
    write_message(&mut schema_bytes, encoded_schema, &options)?;

    let mut encoded_batches = Vec::with_capacity(batches.len());
    for batch in &batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let (dictionaries, encoded) =
            generator.encode(batch, &mut tracker, &options, &mut compression)?;
        let mut data = Vec::new();
        for dictionary in dictionaries {
            write_message(&mut data, dictionary, &options)?;
        }
        write_message(&mut data, encoded, &options)?;
        encoded_batches.push(ArrowIpcBatch {
            data: base64_string(&data),
            row_count: batch.num_rows(),
        });
    }
    Ok((
        columns,
        ArrowIpc {
            schema: base64_string(&schema_bytes),
            batches: encoded_batches,
        },
    ))
}

type Rows = Vec<serde_json::Map<String, serde_json::Value>>;

/// Runs one statement of a type `allowed` names and returns its result columns and rows.
fn run_statement(
    session: &Session,
    sql: &str,
    allowed: &[String],
    typed_values: bool,
) -> anyhow::Result<(Vec<Column>, Rows)> {
    let statement = session.prepare_allowed(sql, allowed)?;
    let (schema, batches) = statement.query_arrow()?;
    let columns = unique_json_columns(with_described_types(
        session,
        sql,
        result_columns(&statement, &schema),
    ));

    let mut rows = Vec::new();
    for batch in &batches {
        for row_idx in 0..batch.num_rows() {
            let mut map = serde_json::Map::new();
            for (col_idx, column) in columns.iter().enumerate() {
                let col = batch.column(col_idx);
                let value = if typed_values {
                    arrow_value_to_typed_json(col.as_ref(), row_idx)?
                } else {
                    arrow_value_to_json(col.as_ref(), row_idx)
                };
                map.insert(column.json_key().to_string(), value);
            }
            rows.push(map);
        }
    }
    Ok((columns, rows))
}

/// Gives later occurrences of a result name a unique JSON key, preserving the SQL names.
/// Consumers use the original names to validate duplicates and anonymous columns. Reserve every
/// original name first so generated keys cannot collide with a distinct result column's name.
/// Arrow results keep their positional schema and need no row keys.
fn unique_json_columns(mut columns: Vec<Column>) -> Vec<Column> {
    use std::collections::{HashMap, HashSet};

    let mut reserved: HashSet<String> = columns.iter().map(|column| column.name.clone()).collect();
    let mut seen = HashSet::new();
    let mut suffixes = HashMap::new();
    for column in &mut columns {
        if seen.insert(column.name.clone()) {
            continue;
        }
        let suffix = suffixes.entry(column.name.clone()).or_insert(1);
        loop {
            let candidate = format!("{}_{suffix}", column.name);
            *suffix += 1;
            if reserved.insert(candidate.clone()) {
                column.row_key = Some(candidate);
                break;
            }
        }
    }
    columns
}

/**
 * Replaces the Arrow-derived type names with the exact ones `DESCRIBE` reports (Arrow folds
 * aliases such as `JSON` into `VARCHAR`). `DESCRIBE` only binds the query, so this costs no
 * execution; statements it cannot describe (DML, DDL) keep the Arrow-derived names.
 */
fn with_described_types(session: &Session, sql: &str, columns: Vec<Column>) -> Vec<Column> {
    let described: Option<Vec<(String, String)>> = (|| {
        let (_, batches) = session
            .prepare_allowed(&format!("DESCRIBE {}", sql), &["SELECT".to_string()])
            .ok()?
            .query_arrow()
            .ok()?;
        let mut described = Vec::new();
        for batch in &batches {
            let names = batch.column(0).as_any().downcast_ref::<StringArray>()?;
            let types = batch.column(1).as_any().downcast_ref::<StringArray>()?;
            for row in 0..batch.num_rows() {
                described.push((names.value(row).to_string(), types.value(row).to_string()));
            }
        }
        Some(described)
    })();
    match described {
        Some(described) if described.len() == columns.len() => columns
            .into_iter()
            .zip(described)
            .map(|(column, (_, type_name))| Column {
                name: column.name,
                type_name,
                row_key: column.row_key,
            })
            .collect(),
        _ => columns,
    }
}

fn result_columns(statement: &Prepared, schema: &Schema) -> Vec<Column> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(idx, field)| Column {
            name: field.name().clone(),
            type_name: column_type_sql(field.data_type(), statement.column_type_id(idx)),
            row_key: None,
        })
        .collect()
}

/// Renders a result column's type as DuckDB SQL, the way `DESCRIBE` prints it
/// (e.g. `DECIMAL(38,9)`, `TIMESTAMP WITH TIME ZONE`, `STRUCT("a" INTEGER[])`).
///
/// The structure comes from the Arrow schema; the column's DuckDB logical type id only
/// disambiguates types Arrow folds into another (HUGEINT exports as DECIMAL(38,0), UUID
/// and ENUM as strings).
pub fn column_type_sql(arrow: &DataType, logical: LogicalTypeId) -> String {
    match logical {
        LogicalTypeId::Hugeint => "HUGEINT".into(),
        LogicalTypeId::UHugeint => "UHUGEINT".into(),
        LogicalTypeId::Uuid => "UUID".into(),
        LogicalTypeId::Enum => "ENUM".into(),
        LogicalTypeId::TimeTZ => "TIME WITH TIME ZONE".into(),
        LogicalTypeId::Bit => "BIT".into(),
        _ => arrow_type_sql(arrow),
    }
}

fn arrow_type_sql(t: &DataType) -> String {
    match t {
        DataType::Null => "\"NULL\"".into(),
        DataType::Boolean => "BOOLEAN".into(),
        DataType::Int8 => "TINYINT".into(),
        DataType::Int16 => "SMALLINT".into(),
        DataType::Int32 => "INTEGER".into(),
        DataType::Int64 => "BIGINT".into(),
        DataType::UInt8 => "UTINYINT".into(),
        DataType::UInt16 => "USMALLINT".into(),
        DataType::UInt32 => "UINTEGER".into(),
        DataType::UInt64 => "UBIGINT".into(),
        DataType::Float16 | DataType::Float32 => "FLOAT".into(),
        DataType::Float64 => "DOUBLE".into(),
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => format!("DECIMAL({},{})", p, s),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "VARCHAR".into(),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "BLOB".into(),
        DataType::Date32 | DataType::Date64 => "DATE".into(),
        DataType::Time32(_) | DataType::Time64(_) => "TIME".into(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP WITH TIME ZONE".into(),
        DataType::Timestamp(unit, None) => match unit {
            duckdb::arrow::datatypes::TimeUnit::Second => "TIMESTAMP_S".into(),
            duckdb::arrow::datatypes::TimeUnit::Millisecond => "TIMESTAMP_MS".into(),
            duckdb::arrow::datatypes::TimeUnit::Nanosecond => "TIMESTAMP_NS".into(),
            duckdb::arrow::datatypes::TimeUnit::Microsecond => "TIMESTAMP".into(),
        },
        DataType::Interval(_) | DataType::Duration(_) => "INTERVAL".into(),
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            format!("{}[]", arrow_type_sql(f.data_type()))
        }
        DataType::Struct(fields) => {
            let parts: Vec<String> = fields
                .iter()
                .map(|f| {
                    format!(
                        "\"{}\" {}",
                        f.name().replace('"', "\"\""),
                        arrow_type_sql(f.data_type())
                    )
                })
                .collect();
            format!("STRUCT({})", parts.join(", "))
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => format!(
                "MAP({}, {})",
                arrow_type_sql(kv[0].data_type()),
                arrow_type_sql(kv[1].data_type())
            ),
            _ => "MAP".into(),
        },
        DataType::Dictionary(_, value) => arrow_type_sql(value),
        other => format!("{:?}", other).to_uppercase(),
    }
}

/// Lossless JSON encoding of one Arrow value, used when a `/query` request sets
/// `typed_values`. Scalars that JSON can hold exactly stay numbers/booleans; decimals,
/// temporals and intervals are strings in Arrow's canonical (ISO-8601) text form; blobs
/// are base64; lists and structs nest.
pub fn arrow_value_to_typed_json(
    array: &dyn ArrowArray,
    idx: usize,
) -> anyhow::Result<serde_json::Value> {
    if array.is_null(idx) {
        return Ok(serde_json::Value::Null);
    }
    Ok(match array.data_type() {
        DataType::Float32 | DataType::Float64 => {
            let v = match array.data_type() {
                DataType::Float32 => array
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .unwrap()
                    .value(idx) as f64,
                _ => array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .value(idx),
            };
            if v.is_nan() {
                serde_json::Value::String("NaN".into())
            } else if v.is_infinite() {
                serde_json::Value::String(if v > 0.0 { "Infinity" } else { "-Infinity" }.into())
            } else {
                arrow_value_to_json(array, idx)
            }
        }
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Utf8
        | DataType::LargeUtf8 => arrow_value_to_json(array, idx),
        DataType::Binary => base64_value(
            array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap()
                .value(idx),
        ),
        DataType::LargeBinary => base64_value(
            array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .value(idx),
        ),
        DataType::FixedSizeBinary(_) => base64_value(
            array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap()
                .value(idx),
        ),
        DataType::List(_) => nested_list(
            array
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap()
                .value(idx)
                .as_ref(),
        )?,
        DataType::LargeList(_) => nested_list(
            array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .unwrap()
                .value(idx)
                .as_ref(),
        )?,
        DataType::FixedSizeList(_, _) => nested_list(
            array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .unwrap()
                .value(idx)
                .as_ref(),
        )?,
        DataType::Struct(_) => {
            let s = array.as_any().downcast_ref::<StructArray>().unwrap();
            let mut map = serde_json::Map::new();
            for (i, name) in s.column_names().iter().enumerate() {
                map.insert(
                    name.to_string(),
                    arrow_value_to_typed_json(s.column(i).as_ref(), idx)?,
                );
            }
            serde_json::Value::Object(map)
        }
        DataType::Map(_, _) => {
            let entries = array
                .as_any()
                .downcast_ref::<MapArray>()
                .unwrap()
                .value(idx);
            let pairs = (0..entries.len())
                .map(|i| {
                    let mut pair = serde_json::Map::new();
                    pair.insert(
                        "key".into(),
                        arrow_value_to_typed_json(entries.column(0).as_ref(), i)?,
                    );
                    pair.insert(
                        "value".into(),
                        arrow_value_to_typed_json(entries.column(1).as_ref(), i)?,
                    );
                    Ok(serde_json::Value::Object(pair))
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            serde_json::Value::Array(pairs)
        }
        DataType::Timestamp(unit, tz) => {
            use duckdb::arrow::array::{
                TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
                TimestampSecondArray,
            };
            use duckdb::arrow::datatypes::TimeUnit;
            use duckdb::arrow::temporal_conversions::{
                timestamp_ms_to_datetime, timestamp_ns_to_datetime, timestamp_s_to_datetime,
                timestamp_us_to_datetime,
            };
            let any = array.as_any();
            let value = match unit {
                TimeUnit::Second => any
                    .downcast_ref::<TimestampSecondArray>()
                    .unwrap()
                    .value(idx),
                TimeUnit::Millisecond => any
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap()
                    .value(idx),
                TimeUnit::Microsecond => any
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap()
                    .value(idx),
                TimeUnit::Nanosecond => any
                    .downcast_ref::<TimestampNanosecondArray>()
                    .unwrap()
                    .value(idx),
            };
            // All DuckDB timestamp precisions use +/-i64::MAX as infinity sentinels.
            // Check before chrono conversion: nanosecond sentinels otherwise look finite.
            if value == i64::MAX || value == -i64::MAX {
                return Ok(serde_json::Value::String(
                    if value > 0 { "infinity" } else { "-infinity" }.into(),
                ));
            }
            let datetime = match unit {
                TimeUnit::Second => timestamp_s_to_datetime(value),
                TimeUnit::Millisecond => timestamp_ms_to_datetime(value),
                TimeUnit::Microsecond => timestamp_us_to_datetime(value),
                TimeUnit::Nanosecond => timestamp_ns_to_datetime(value),
            };
            match datetime {
                // DuckDB stores TIMESTAMPTZ as a UTC instant; the zone only affects display.
                Some(dt) => serde_json::Value::String(format!(
                    "{}{}",
                    dt.format("%Y-%m-%dT%H:%M:%S%.f"),
                    if tz.is_some() { "Z" } else { "" }
                )),
                None => anyhow::bail!(
                    "timestamp {value} ({unit:?} since the Unix epoch) is outside the supported datetime range"
                ),
            }
        }
        // Decimals, dates, times, intervals, dictionaries (ENUM): Arrow's formatter
        // renders these exactly.
        _ => match ArrayFormatter::try_new(array, &FormatOptions::default()) {
            Ok(formatter) => serde_json::Value::String(formatter.value(idx).to_string()),
            Err(_) => serde_json::Value::String(format!("[{:?}]", array.data_type())),
        },
    })
}

fn nested_list(values: &dyn ArrowArray) -> anyhow::Result<serde_json::Value> {
    Ok(serde_json::Value::Array(
        (0..values.len())
            .map(|i| arrow_value_to_typed_json(values, i))
            .collect::<anyhow::Result<Vec<_>>>()?,
    ))
}

fn base64_string(bytes: &[u8]) -> String {
    match base64_value(bytes) {
        serde_json::Value::String(s) => s,
        _ => unreachable!(),
    }
}

fn base64_value(bytes: &[u8]) -> serde_json::Value {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[n as usize & 63] as char
        } else {
            '='
        });
    }
    serde_json::Value::String(out)
}

fn arrow_value_to_json(array: &dyn ArrowArray, idx: usize) -> serde_json::Value {
    if array.is_null(idx) {
        return serde_json::Value::Null;
    }
    match array.data_type() {
        DataType::Boolean => {
            let v = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(idx);
            serde_json::Value::Bool(v)
        }
        DataType::Int8 => serde_json::Value::Number(
            array
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap()
                .value(idx)
                .into(),
        ),
        DataType::Int16 => serde_json::Value::Number(
            array
                .as_any()
                .downcast_ref::<Int16Array>()
                .unwrap()
                .value(idx)
                .into(),
        ),
        DataType::Int32 => serde_json::Value::Number(
            array
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(idx)
                .into(),
        ),
        DataType::Int64 => serde_json::Value::Number(
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(idx)
                .into(),
        ),
        DataType::UInt8 => serde_json::Value::Number(
            array
                .as_any()
                .downcast_ref::<UInt8Array>()
                .unwrap()
                .value(idx)
                .into(),
        ),
        DataType::UInt16 => serde_json::Value::Number(
            array
                .as_any()
                .downcast_ref::<UInt16Array>()
                .unwrap()
                .value(idx)
                .into(),
        ),
        DataType::UInt32 => serde_json::Value::Number(
            array
                .as_any()
                .downcast_ref::<UInt32Array>()
                .unwrap()
                .value(idx)
                .into(),
        ),
        DataType::UInt64 => serde_json::Value::Number(
            array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(idx)
                .into(),
        ),
        DataType::Float32 => {
            let v = array
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .value(idx);
            serde_json::Number::from_f64(v as f64)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null)
        }
        DataType::Float64 => {
            let v = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(idx);
            serde_json::Number::from_f64(v)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null)
        }
        DataType::Decimal128(_, scale) => {
            let raw = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .value(idx);
            let divisor = 10_f64.powi(*scale as i32);
            serde_json::Number::from_f64(raw as f64 / divisor)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null)
        }
        DataType::Utf8 => serde_json::Value::String(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(idx)
                .to_string(),
        ),
        DataType::LargeUtf8 => serde_json::Value::String(
            array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .unwrap()
                .value(idx)
                .to_string(),
        ),
        // Dates, timestamps, intervals, structs, lists — stringify for now
        other => serde_json::Value::String(format!("[{:?}]", other)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::egress::testing::Origin;
    use duckdb::arrow::record_batch::RecordBatch;

    #[test]
    fn test_athena_mode_sql_wrap() {
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        assert_eq!(
            copy_to_s3(
                &session,
                "SELECT * FROM t -- note",
                "s3://bucket/o'utput.csv"
            )
            .unwrap(),
            "COPY (\nSELECT * FROM t -- note\n) TO 's3://bucket/o''utput.csv' (FORMAT CSV, HEADER)"
        );
    }

    #[test]
    fn test_variable_substitution() {
        let mut vars = std::collections::HashMap::new();
        vars.insert("table".to_string(), "my_table".to_string());
        vars.insert("limit".to_string(), "100".to_string());
        let sql = apply_variables("SELECT * FROM {{table}} LIMIT {{limit}}", &vars);
        assert_eq!(sql, "SELECT * FROM my_table LIMIT 100");
    }

    #[test]
    fn test_escape_sql() {
        assert_eq!(escape_sql("O'Brien"), "O''Brien");
        assert_eq!(escape_sql("normal"), "normal");
    }

    #[test]
    fn test_farm_fingerprint_matches_bigquery_for_string_and_bytes() {
        let conn = open_conn().unwrap();
        let (first, second, third, bytes, null_string, null_bytes): (
            i64,
            i64,
            i64,
            i64,
            Option<i64>,
            Option<i64>,
        ) = conn
            .query_row(
                "SELECT
                    farm_fingerprint('1footrue'),
                    farm_fingerprint('2applefalse'),
                    farm_fingerprint('3true'),
                    farm_fingerprint(CAST('1footrue' AS BLOB)),
                    farm_fingerprint(NULL::VARCHAR),
                    farm_fingerprint(NULL::BLOB)",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ))
                },
            )
            .unwrap();

        // Values from BigQuery's FARM_FINGERPRINT documentation. The first and third
        // vectors also ensure hashes with the high bit set are returned as signed INT64.
        assert_eq!(first, -1_541_654_101_129_638_711);
        assert_eq!(second, 2_794_438_866_806_483_259);
        assert_eq!(third, -4_880_158_226_897_771_312);
        assert_eq!(bytes, first);
        assert_eq!(null_string, None);
        assert_eq!(null_bytes, None);
    }

    #[test]
    fn test_farm_fingerprint_hashes_inputs_longer_than_64_bytes() {
        // 5868382771906808855 (0x5170af09fd870c17) is what live BigQuery answers for both
        // FARM_FINGERPRINT(REPEAT('x', 128)) and its BYTES form, and what Google's reference
        // implementation returns for the same 128 bytes: `Fingerprint64`, the alias of
        // `farmhashna::Hash64`, whose loop runs `(len - 1) / 64` times. 128 is both >64 and a
        // multiple of 64, the length where the `farmhash` crate loops one time too many;
        // `farmhash2` carries that one-line fix (seiflotfy/rust-farmhash#16).
        let conn = open_conn().unwrap();
        let (long_string, long_bytes): (i64, i64) = conn
            .query_row(
                "SELECT
                    farm_fingerprint(repeat('x', 128)),
                    farm_fingerprint(CAST(repeat('x', 128) AS BLOB))",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();

        assert_eq!(long_string, 5_868_382_771_906_808_855);
        assert_eq!(long_bytes, long_string);
    }

    #[test]
    fn test_hll_functions_use_bigquery_compatible_zetasketch_bytes() {
        let conn = open_conn().unwrap();
        let (serialized, extracted, merged_raw): (String, i64, i64) = conn
            .query_row(
                "SELECT
                    (SELECT to_base64(floci_hll_init(name, 15)) FROM (VALUES ('ip1')) AS input(name)),
                    floci_hll_extract(from_base64('CHAQARgCIAuCBwsQARgPIBQyA9bwNQ==')),
                    (SELECT floci_hll_merge(sketch) FROM (VALUES
                        (from_base64('CHAQARgCIAiCBwsQARgPIBQyA5ajLg==')),
                        (from_base64('CHAQAhgCIAiCBw8QAhgPIBQyB6z8INWlrwE='))
                    ) AS input(sketch))",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();

        assert_eq!(serialized, "CHAQARgCIAuCBwsQARgPIBQyA9bwNQ==");
        assert_eq!(extracted, 1);
        assert_eq!(merged_raw, 3);
        assert!(parse_hll(b"CHAQARgCIAuCBwsQARgPIBQyA9bwNQ==").is_err());
    }

    #[test]
    fn test_hll_init_precisions_reproduce_bigquery_sketch_bytes() {
        // Sketches of UNNEST([1, 2, 3]) produced by live BigQuery's HLL_COUNT.INIT(x, p) for
        // every precision it accepts. The sparse precision is capped at 25, so precisions
        // 21-24 would otherwise ask the sketch library for `normal + 5` and fail.
        let bigquery_sketches = [
            (10, "CHAQAxgCIAiCBw8QAxgKIA8yB/GDAdMcyBg="),
            (11, "CHAQAxgCIAiCBw8QAxgLIBAyB+KHAqY5kTE="),
            (12, "CHAQAxgCIAiCBw8QAxgMIBEyB8WPBMtyomI="),
            (13, "CHAQAxgCIAiCBxEQAxgNIBIyCYufCNqpA96/KA=="),
            (14, "CHAQAxgCIAiCBxEQAxgOIBMyCZa+ELXTBrf/UA=="),
            (15, "CHAQAxgCIAiCBxIQAxgPIBQyCqz8IOqmDev+oQE="),
            (16, "CHAQAxgCIAiCBxEQAxgQIBUyCdj4QampDqykDA=="),
            (17, "CHAQAxgCIAiCBxIQAxgRIBYyCrDxgwHS0hzYyBg="),
            (18, "CHAQAxgCIAiCBxMQAxgSIBcyC4SIwQKwkTGNrJ0J"),
            (19, "CHAQAxgCIAiCBxIQAxgTIBgyCsHFjwTHynLgomI="),
            (20, "CHAQAxgCIAiCBxQQAxgUIBkyDIOLnwiNleUBwcXEAQ=="),
            (21, "CHAQAxgCIAiCBxQQAxgVIBkyDIOLnwjO2qkD8JrIXA=="),
            (22, "CHAQAxgCIAiCBxUQAxgWIBkyDYOLnwjO2qkDsJvZxAE="),
            (23, "CHAQAxgCIAiCBxUQAxgXIBkyDYOLnwjO2qkDsJz7lAM="),
            (24, "CHAQAxgCIAiCBxUQAxgYIBkyDYOLnwjO2qkDsJ6/tQY="),
        ];
        let conn = open_conn().unwrap();
        for (precision, expected) in bigquery_sketches {
            let actual: String = conn
                .query_row(
                    &format!(
                        "SELECT to_base64(floci_hll_init(value, {precision})) \
                         FROM (SELECT * FROM (VALUES (1), (2), (3)) AS rows(value))"
                    ),
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(actual, expected, "precision {precision}");
        }
    }

    #[test]
    fn test_hll_and_net_rejections_quote_bigquery() {
        let conn = open_conn().unwrap();
        let message = |sql: &str| {
            conn.query_row(sql, [], |_| Ok(()))
                .expect_err(sql)
                .to_string()
        };

        assert!(
            message("SELECT floci_hll_init(value, 9) FROM (VALUES (1)) AS input(value)")
                .contains("Argument 2 to HLL_COUNT.INIT must be between 10 and 24"),
        );
        assert!(
            message("SELECT floci_hll_init(value, 25) FROM (VALUES (1)) AS input(value)")
                .contains("Argument 2 to HLL_COUNT.INIT must be between 10 and 24"),
        );
        // NUMERIC/BIGNUMERIC match no overload, so DuckDB reports the call as a binder failure.
        assert!(
            message(
                "SELECT floci_hll_init(value, 15) FROM (VALUES (CAST(1.5 AS DECIMAL(10, 4)))) AS input(value)"
            )
            .contains("No function matches the given name and argument types 'floci_hll_init"),
        );
        assert!(
            message("SELECT ip_from_string('nope')")
                .contains("NET.IP_FROM_STRING() encountered an unparseable IP-address: nope")
        );
        assert!(message("SELECT ip_to_string(FROM_HEX('010203'))").contains(
            "NET.IP_TO_STRING() encountered an invalid IP address. Expected 4 (for IPv4) or 16 (for IPv6) bytes but got 3"
        ));
        assert!(message("SELECT ip_trunc(FROM_HEX('010203'), 8::BIGINT)").contains(
            "The first argument of NET.IP_TRUNC() must have length 4 (for IPv4) or 16 (for IPv6); got 3"
        ));
        assert!(
            message("SELECT ip_trunc(ip_from_string('10.0.0.1'), 33::BIGINT)").contains(
                "The second argument of NET.IP_TRUNC() must be between 0 and 8 * LENGTH(first argument); got 33"
            ),
        );
        assert!(
            message("SELECT ip_trunc(ip_from_string('10.0.0.1'), -1::BIGINT)").contains(
                "The second argument of NET.IP_TRUNC() must be between 0 and 8 * LENGTH(first argument); got -1"
            ),
        );
    }

    #[test]
    fn test_length_functions_distinguish_characters_from_bytes() {
        let conn = open_conn().unwrap();
        let lengths: (i64, i64, i64, i64, i64, i64, i64, i64) = conn
            .query_row(
                "SELECT
                   floci_length('hé'),
                   floci_length(from_hex('00FF')),
                   floci_byte_length('hé'),
                   floci_byte_length(from_hex('00FF')),
                   floci_length('é'),
                   floci_byte_length('é'),
                   floci_length('👨‍👩‍👧‍👦'),
                   floci_byte_length('👨‍👩‍👧‍👦')",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,
                    ))
                },
            )
            .unwrap();

        assert_eq!(lengths, (2, 2, 3, 2, 2, 3, 7, 25));
    }

    #[test]
    fn test_hll_init_streams_the_group_instead_of_materialising_it() {
        let conn = open_conn().unwrap();
        // Ten million BIGINTs are 80 MB before the list around them is counted, which does not fit
        // in the 64 MB limit: collecting the group the way the previous scalar over `list(...)`
        // had to fails there. The aggregate keeps only the sketch, so the query stays within it.
        conn.execute_batch("SET memory_limit = '64MB';").unwrap();
        let estimate: i64 = conn
            .query_row(
                "SELECT floci_hll_extract(floci_hll_init(value)) FROM range(10000000) AS values(value)",
                [],
                |row| row.get(0),
            )
            .unwrap();

        assert!(estimate > 9_000_000, "estimate was {estimate}");
    }

    #[test]
    fn test_hll_functions_compose_through_an_aggregate_cte() {
        let conn = open_conn().unwrap();
        let (extracted, merged): (i64, i64) = conn
            .query_row(
                "WITH users(name) AS (VALUES ('ana'), ('bo'), ('cyd')),
                 sketches AS (
                   SELECT floci_hll_init(DISTINCT name, 20) AS sketch FROM users GROUP BY ()
                 )
                 SELECT floci_hll_extract(sketch),
                   (SELECT floci_hll_merge(value)
                    FROM (SELECT sketch AS value UNION ALL SELECT sketch) AS values)
                 FROM sketches",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();

        assert_eq!(extracted, 3);
        assert_eq!(merged, 3);
    }

    #[test]
    fn test_hll_init_returns_null_without_non_null_inputs() {
        let conn = open_conn().unwrap();
        let (all_null, no_rows): (Option<Vec<u8>>, Option<Vec<u8>>) = conn
            .query_row(
                "SELECT
                   (SELECT floci_hll_init(value, 15) FROM (VALUES (CAST(NULL AS VARCHAR))) AS input(value)),
                   (SELECT floci_hll_init(value, 15)
                    FROM (SELECT 'never' AS value WHERE FALSE) AS input(value))",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();

        assert_eq!(all_null, None);
        assert_eq!(no_rows, None);
    }

    #[test]
    fn test_blob_bitwise_operators_preserve_width_and_use_big_endian_bits() {
        let conn = open_conn().unwrap();
        let (shifted, masked, bit_is_set): (Vec<u8>, Vec<u8>, bool) = conn
            .query_row(
                "SELECT FROM_HEX('0102') << 4,
                        FROM_HEX('12f0') & FROM_HEX('0ff0'),
                        BIT_COUNT(FROM_HEX('10') &
                          (concat(repeat(FROM_HEX('00'), 0), FROM_HEX('01')) << 4)) != 0",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();

        assert_eq!(shifted, vec![0x10, 0x20]);
        assert_eq!(masked, vec![0x02, 0xf0]);
        assert!(bit_is_set);
    }

    #[test]
    fn test_hll_merge_reports_a_sketch_that_cannot_be_combined() {
        // Sketches of different value types cannot be merged into one estimate, and BigQuery
        // raises an error for them. One sketch per file lets a parallel plan build a state of a
        // single type per scan task, so the mismatch surfaces where the partial states are
        // combined; that failure used to be dropped and the estimate only counted one file.
        let dir =
            std::env::temp_dir().join(format!("floci-duck-hll-combine-{}", std::process::id()));
        let path = dir.to_str().unwrap().to_string();
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let conn = open_conn().unwrap();
        conn.execute_batch("SET threads = 4;").unwrap();
        conn.execute_batch(&format!(
            "COPY (SELECT 0 AS g, floci_hll_init(value) AS sketch FROM range(1000) AS values(value))
             TO '{path}/integers.parquet' (FORMAT PARQUET);
             COPY (SELECT 0 AS g, floci_hll_init('tag' || value) AS sketch FROM range(1000) AS values(value))
             TO '{path}/strings.parquet' (FORMAT PARQUET);"
        ))
        .unwrap();

        let message = conn
            .query_row(
                &format!(
                    "SELECT floci_hll_merge(sketch)
                     FROM read_parquet('{path}/*.parquet')
                     GROUP BY g"
                ),
                [],
                |row| row.get::<_, i64>(0),
            )
            .expect_err("merging sketches of different types must fail")
            .to_string();

        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            message.contains("incompatible with aggregator of type"),
            "{message}"
        );
    }

    #[test]
    fn test_floci_to_json_string_uses_canonical_fractional_second_widths() {
        let conn = open_conn().unwrap();
        let (millis, datetime, timestamp): (String, String, String) = conn
            .query_row(
                "SELECT
                   floci_to_json_string(TIMESTAMP '2021-07-11 06:07:08.120000'),
                   floci_to_json_string(TIMESTAMP '2021-07-11 06:07:08.123400'),
                   floci_to_json_string(TIMESTAMPTZ '2021-07-11 06:07:08.123400+00')",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();

        assert_eq!(millis, r#""2021-07-11T06:07:08.120""#);
        assert_eq!(datetime, r#""2021-07-11T06:07:08.123400""#);
        assert_eq!(timestamp, r#""2021-07-11T06:07:08.123400Z""#);
    }

    #[test]
    fn test_floci_to_json_string_honors_pretty_print_and_propagates_nulls() {
        let conn = open_conn().unwrap();
        let (null_value, pretty, null_pretty): (String, String, Option<String>) = conn
            .query_row(
                "SELECT
                   floci_to_json_string(CAST(NULL AS VARCHAR)),
                   floci_to_json_string({'id': 1, 'coordinates': [10, 20]}, TRUE),
                   floci_to_json_string({'id': 1}, CAST(NULL AS BOOLEAN))",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();

        assert_eq!(null_value, "null");
        assert_eq!(
            pretty,
            "{\n  \"id\": 1,\n  \"coordinates\": [\n    10,\n    20\n  ]\n}"
        );
        assert_eq!(null_pretty, None);
    }

    #[test]
    fn test_floci_to_json_string_preserves_timestamp_types_recursively() {
        let conn = open_conn().unwrap();
        let (timestamp, timestamptz, nested, ordinary_string, null, decimal, negative_decimal): (
            String,
            String,
            String,
            String,
            String,
            String,
            String,
        ) = conn
            .query_row(
                "SELECT
                    floci_to_json_string(TIMESTAMP '2024-01-02 03:04:05.123456'),
                    floci_to_json_string(TIMESTAMPTZ '2024-01-02 03:04:05.123456+00'),
                    floci_to_json_string({
                        'at': TIMESTAMPTZ '2024-01-02 03:04:05.123456+00',
                        'local_at': TIMESTAMP '2024-01-03 04:05:06',
                        'events': [
                            TIMESTAMPTZ '2024-01-03 04:05:06+00',
                            NULL::TIMESTAMPTZ
                        ]
                    }),
                    floci_to_json_string('2024-01-02 03:04:05+00'),
                    floci_to_json_string(NULL::TIMESTAMPTZ),
                    floci_to_json_string(CAST('123.4500' AS DECIMAL(10, 4))),
                    floci_to_json_string(CAST('-0.0012' AS DECIMAL(10, 4)))",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                    ))
                },
            )
            .unwrap();

        assert_eq!(timestamp, "\"2024-01-02T03:04:05.123456\"");
        assert_eq!(timestamptz, "\"2024-01-02T03:04:05.123456Z\"");
        assert_eq!(
            nested,
            r#"{"at":"2024-01-02T03:04:05.123456Z","local_at":"2024-01-03T04:05:06","events":["2024-01-03T04:05:06Z",null]}"#
        );
        assert_eq!(ordinary_string, "\"2024-01-02 03:04:05+00\"");
        assert_eq!(null, "null");
        assert_eq!(decimal, "\"123.45\"");
        assert_eq!(negative_decimal, "\"-0.0012\"");
    }

    #[test]
    fn test_floci_to_json_string_quotes_fractional_decimals_like_bigquery() {
        let conn = open_conn().unwrap();
        // BigQuery serializes a NUMERIC/BIGNUMERIC as a JSON string when it has a fractional
        // part and as a JSON number when the value is integral, dropping the trailing zeros.
        let (fractional, integral, negative, nested): (String, String, String, String) = conn
            .query_row(
                "SELECT
                    floci_to_json_string(CAST('1.500' AS DECIMAL(10, 4))),
                    floci_to_json_string(CAST('10.00' AS DECIMAL(10, 4))),
                    floci_to_json_string(CAST('-0.500' AS DECIMAL(10, 4))),
                    floci_to_json_string([
                        CAST('1.50' AS DECIMAL(10, 4)),
                        CAST('2.0' AS DECIMAL(10, 4))
                    ])",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();

        assert_eq!(fractional, "\"1.5\"");
        assert_eq!(integral, "10");
        assert_eq!(negative, "\"-0.5\"");
        assert_eq!(nested, "[\"1.5\",2]");
    }

    #[test]
    fn test_floci_to_json_string_quotes_integral_decimals_beyond_the_json_number_range() {
        let conn = open_conn().unwrap();
        // Live BigQuery answers these for TO_JSON_STRING: a JSON number only holds the integral
        // values up to 2^53 exactly, so anything beyond it is quoted like a fractional value.
        let (at_limit, beyond, negative_limit, negative_beyond, huge): (
            String,
            String,
            String,
            String,
            String,
        ) = conn
            .query_row(
                "SELECT
                    floci_to_json_string(CAST('9007199254740992' AS DECIMAL(38, 0))),
                    floci_to_json_string(CAST('9007199254740993' AS DECIMAL(38, 0))),
                    floci_to_json_string(CAST('-9007199254740992' AS DECIMAL(38, 0))),
                    floci_to_json_string(CAST('-9007199254740994' AS DECIMAL(38, 0))),
                    floci_to_json_string(CAST('99999999999999999999999999999999999999' AS DECIMAL(38, 0)))",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .unwrap();

        assert_eq!(at_limit, "9007199254740992");
        assert_eq!(beyond, "\"9007199254740993\"");
        assert_eq!(negative_limit, "-9007199254740992");
        assert_eq!(negative_beyond, "\"-9007199254740994\"");
        assert_eq!(huge, "\"99999999999999999999999999999999999999\"");
    }

    #[test]
    fn test_floci_to_json_string_preserves_nested_json_values() {
        let conn = open_conn().unwrap();
        let encoded: String = conn
            .query_row(
                "SELECT floci_to_json_string([
                    JSON '1',
                    JSON '20',
                    JSON '[20, \"This is a string\", {\"a\": 1}]'
                ])",
                [],
                |row| row.get(0),
            )
            .unwrap();

        assert_eq!(encoded, r#"[1,20,[20,"This is a string",{"a":1}]]"#);
    }

    #[test]
    fn test_json_extract_array_supports_default_path_and_input_overloads() {
        let conn = open_conn().unwrap();
        let (string_type, json_type, first): (String, String, String) = conn
            .query_row(
                "SELECT
                   typeof(json_extract_array('[1, {\"a\": 2}]')),
                   typeof(json_extract_array(JSON '[1, {\"a\": 2}]')),
                   json_extract_array('[1, {\"a\": 2}]')[1]",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();

        assert_eq!(string_type, "VARCHAR[]");
        assert_eq!(json_type, "JSON[]");
        assert_eq!(first, "1");
    }

    #[test]
    fn test_to_json_string_matches_bigquery_numeric_encoding_boundaries() {
        let conn = open_conn().unwrap();
        let values: (String, String, String, String, String) = conn
            .query_row(
                "SELECT
                   floci_to_json_string(9007199254740992::BIGINT),
                   floci_to_json_string(9007199254740993::BIGINT),
                   floci_to_json_string('NaN'::DOUBLE),
                   floci_to_json_string('Infinity'::DOUBLE),
                   floci_to_json_string('-Infinity'::DOUBLE)",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .unwrap();

        assert_eq!(values.0, "9007199254740992");
        assert_eq!(values.1, r#""9007199254740993""#);
        assert_eq!(values.2, r#""NaN""#);
        assert_eq!(values.3, r#""Infinity""#);
        assert_eq!(values.4, r#""-Infinity""#);
    }

    #[test]
    fn test_query_returning_in_memory() {
        let conn = Connection::open_in_memory().unwrap();
        let mut stmt = conn
            .prepare("SELECT 42 AS answer, 'hello' AS greeting")
            .unwrap();
        let batches: Vec<RecordBatch> = stmt.query_arrow([]).unwrap().collect();
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        let schema = batch.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, vec!["answer", "greeting"]);
        assert_eq!(batch.num_rows(), 1);

        let answer = arrow_value_to_json(batch.column(0).as_ref(), 0);
        let greeting = arrow_value_to_json(batch.column(1).as_ref(), 0);
        assert_eq!(answer, serde_json::Value::Number(42.into()));
        assert_eq!(greeting, serde_json::Value::String("hello".to_string()));
    }

    fn select_only() -> Vec<String> {
        vec!["SELECT".to_string()]
    }

    fn run(sql: &str, typed_values: bool) -> QueryOutput {
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        session.execute_batch("SET TimeZone = 'UTC';").unwrap();
        let statement = session.prepare_allowed(sql, &select_only()).unwrap();
        let (schema, batches) = statement.query_arrow().unwrap();
        let columns = result_columns(&statement, &schema);
        let mut rows = Vec::new();
        for batch in &batches {
            for row in 0..batch.num_rows() {
                let mut map = serde_json::Map::new();
                for (col, field) in batch.schema().fields().iter().enumerate() {
                    let array = batch.column(col);
                    let value = if typed_values {
                        arrow_value_to_typed_json(array.as_ref(), row).unwrap()
                    } else {
                        arrow_value_to_json(array.as_ref(), row)
                    };
                    map.insert(field.name().clone(), value);
                }
                rows.push(map);
            }
        }
        QueryOutput {
            columns,
            rows,
            followup: None,
            arrow: None,
        }
    }

    const TYPED_SQL: &str = "SELECT 1.25::DECIMAL(38,9) AS num, DATE '2024-01-02' AS d, \
        TIMESTAMPTZ '2024-01-02 03:04:05.123456+00' AS ts, TIMESTAMP '2024-01-02 03:04:05' AS dt, \
        [1, 2] AS arr, {'x': 1, 'y': 'z'} AS st, 'hi'::BLOB AS b, count_if(true) AS c, \
        'NaN'::DOUBLE AS nan";

    #[test]
    fn test_columns_report_duckdb_types() {
        let out = run(TYPED_SQL, false);
        let types: Vec<(&str, &str)> = out
            .columns
            .iter()
            .map(|c| (c.name.as_str(), c.type_name.as_str()))
            .collect();
        assert_eq!(
            types,
            vec![
                ("num", "DECIMAL(38,9)"),
                ("d", "DATE"),
                ("ts", "TIMESTAMP WITH TIME ZONE"),
                ("dt", "TIMESTAMP"),
                ("arr", "INTEGER[]"),
                ("st", "STRUCT(\"x\" INTEGER, \"y\" VARCHAR)"),
                ("b", "BLOB"),
                ("c", "HUGEINT"),
                ("nan", "DOUBLE"),
            ]
        );
    }

    #[test]
    fn test_described_types_keep_type_aliases() {
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        let sql = "SELECT '{\"a\": 1}'::JSON AS j, 1::HUGEINT AS h, 'x' AS s";
        let statement = session.prepare_allowed(sql, &select_only()).unwrap();
        let (schema, _) = statement.query_arrow().unwrap();
        let columns = with_described_types(&session, sql, result_columns(&statement, &schema));
        let types: Vec<&str> = columns.iter().map(|c| c.type_name.as_str()).collect();
        assert_eq!(types, vec!["JSON", "HUGEINT", "VARCHAR"]);

        // DML cannot be described; the Arrow-derived names remain.
        session
            .execute_batch("CREATE TABLE t (x INTEGER);")
            .unwrap();
        let insert = session
            .prepare_allowed("INSERT INTO t VALUES (1)", &["INSERT".to_string()])
            .unwrap();
        let (schema, _) = insert.query_arrow().unwrap();
        let columns = with_described_types(
            &session,
            "INSERT INTO t VALUES (1)",
            result_columns(&insert, &schema),
        );
        assert_eq!(columns[0].type_name, "BIGINT");
    }

    #[test]
    fn test_columns_present_for_empty_results() {
        let out = run("SELECT 1 AS a, 'x' AS b WHERE false", false);
        assert!(out.rows.is_empty());
        assert_eq!(out.columns.len(), 2);
        assert_eq!(out.columns[0].type_name, "INTEGER");
    }

    #[test]
    fn test_typed_values_are_lossless() {
        let row = &run(TYPED_SQL, true).rows[0];
        assert_eq!(row["num"], serde_json::json!("1.250000000"));
        assert_eq!(row["d"], serde_json::json!("2024-01-02"));
        assert_eq!(row["ts"], serde_json::json!("2024-01-02T03:04:05.123456Z"));
        assert_eq!(row["dt"], serde_json::json!("2024-01-02T03:04:05"));
        assert_eq!(row["arr"], serde_json::json!([1, 2]));
        assert_eq!(row["st"], serde_json::json!({"x": 1, "y": "z"}));
        assert_eq!(row["b"], serde_json::json!("aGk="));
        assert_eq!(row["c"], serde_json::json!("1"));
        assert_eq!(row["nan"], serde_json::json!("NaN"));
    }

    #[test]
    fn test_untyped_values_keep_the_legacy_encoding() {
        // Existing /query callers (floci S3 Select) must see exactly the old output.
        let row = &run(TYPED_SQL, false).rows[0];
        assert_eq!(row["num"], serde_json::json!(1.25));
        assert_eq!(row["d"], serde_json::json!("[Date32]"));
        assert!(row["arr"].as_str().unwrap().starts_with("[List("));
        assert_eq!(row["nan"], serde_json::Value::Null);
    }

    #[test]
    fn test_json_results_preserve_duplicate_names_and_reserved_suffixes() {
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        for typed in [false, true] {
            let (columns, rows) = run_statement(
                &session,
                "SELECT 1 AS id, 2 AS id, 3 AS id_1, 4 AS id, 5 AS id_2, 6 AS \"ID\"",
                &select_only(),
                typed,
            )
            .unwrap();
            assert_eq!(
                columns.iter().map(Column::json_key).collect::<Vec<_>>(),
                ["id", "id_3", "id_1", "id_4", "id_2", "ID"]
            );
            assert_eq!(
                rows[0],
                serde_json::json!({"id":1,"id_3":2,"id_1":3,"id_4":4,"id_2":5,"ID":6})
                    .as_object()
                    .unwrap()
                    .clone()
            );

            let (columns, rows) = run_statement(
                &session,
                "SELECT a.id, b.id FROM range(5000) a(id) CROSS JOIN (VALUES (7)) b(id) ORDER BY a.id",
                &select_only(),
                typed,
            ).unwrap();
            assert_eq!(columns[0].name, "id");
            assert_eq!(columns[1].name, "id");
            assert_eq!(columns[1].json_key(), "id_1");
            assert_eq!(rows.len(), 5000);
            assert_eq!(rows[4999]["id"], serde_json::json!(4999));
            assert_eq!(rows[4999]["id_1"], serde_json::json!(7));

            let (columns, rows) = run_statement(
                &session,
                "SELECT 1 AS x, 2 AS x WHERE false",
                &select_only(),
                typed,
            )
            .unwrap();
            assert!(rows.is_empty());
            assert_eq!(columns[0].name, "x");
            assert_eq!(columns[1].name, "x");
            assert_eq!(columns[1].json_key(), "x_1");
        }
    }

    #[test]
    fn test_duplicate_names_in_request_followups_and_arrow_results() {
        use duckdb::arrow::array::Int32Array;
        use std::io::Cursor;

        if !request_extensions() {
            return;
        }
        for typed in [false, true] {
            for arrow in [false, true] {
                let request = serde_json::from_value(serde_json::json!({
                    "sql":"SELECT 1::INTEGER AS id, 2::INTEGER AS id",
                    "followup_sql":"SELECT 3 AS id, 4 AS id, 5 AS id_1",
                    "s3_endpoint":"http://localhost:4566",
                    "typed_values":typed,
                    "arrow_ipc":arrow,
                }))
                .unwrap();
                let output = execute_query_returning(request).unwrap();
                if let Some(ipc) = output.arrow {
                    assert!(output.rows.is_empty());
                    assert_eq!(output.columns[0].name, "id");
                    assert_eq!(output.columns[1].name, "id");
                    let mut stream = decode_base64(&ipc.schema);
                    for batch in ipc.batches {
                        stream.extend(decode_base64(&batch.data));
                    }
                    let mut reader =
                        arrow_ipc::reader::StreamReader::try_new(Cursor::new(stream), None)
                            .unwrap();
                    let batch = reader.next().unwrap().unwrap();
                    assert_eq!(batch.schema().field(0).name(), "id");
                    assert_eq!(batch.schema().field(1).name(), "id");
                    for (index, expected) in [(0, 1), (1, 2)] {
                        assert_eq!(
                            batch
                                .column(index)
                                .as_any()
                                .downcast_ref::<Int32Array>()
                                .unwrap()
                                .value(0),
                            expected
                        );
                    }
                } else {
                    assert_eq!(output.columns[0].name, "id");
                    assert_eq!(output.columns[1].name, "id");
                    assert_eq!(output.columns[1].json_key(), "id_1");
                    assert_eq!(output.rows[0]["id"], serde_json::json!(1));
                    assert_eq!(output.rows[0]["id_1"], serde_json::json!(2));
                }
                let followup = output.followup.unwrap();
                assert_eq!(followup.columns[1].name, "id");
                assert_eq!(followup.columns[1].json_key(), "id_2");
                assert_eq!(followup.rows[0]["id"], serde_json::json!(3));
                assert_eq!(followup.rows[0]["id_2"], serde_json::json!(4));
                assert_eq!(followup.rows[0]["id_1"], serde_json::json!(5));
            }
        }
    }

    #[test]
    fn test_to_json_string_preserves_uuid_bits_in_scalars_and_nested_values() {
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        for uuid in [
            "00112233-4455-6677-8899-aabbccddeeff",
            "80112233-4455-6677-8899-aabbccddeeff",
            "00000000-0000-0000-0000-000000000000",
            "ffffffff-ffff-ffff-ffff-ffffffffffff",
        ] {
            let sql = format!(
                "SELECT floci_to_json_string('{uuid}'::UUID), \
                 floci_to_json_string({{'id':'{uuid}'::UUID,'ids':['{uuid}'::UUID,NULL::UUID]}})"
            );
            let (scalar, nested): (String, String) = conn
                .query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&scalar).unwrap(),
                serde_json::json!(uuid)
            );
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&nested).unwrap(),
                serde_json::json!({"id":uuid,"ids":[uuid,null]})
            );
            let (_, rows) = run_statement(
                &session,
                &format!("SELECT '{uuid}'::UUID AS id, NULL::UUID AS missing"),
                &select_only(),
                true,
            )
            .unwrap();
            assert_eq!(rows[0]["id"], serde_json::json!(uuid));
            assert!(rows[0]["missing"].is_null());
        }
        let null: String = conn
            .query_row("SELECT floci_to_json_string(NULL::UUID)", [], |r| r.get(0))
            .unwrap();
        assert_eq!(null, "null");
    }

    #[test]
    fn test_typed_timestamp_infinities_in_all_precisions_and_nested_values() {
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        for kind in [
            "TIMESTAMP_S",
            "TIMESTAMP_MS",
            "TIMESTAMP",
            "TIMESTAMP_NS",
            "TIMESTAMPTZ",
        ] {
            let sql = format!(
                "SELECT 'infinity'::{kind} AS pos, '-infinity'::{kind} AS neg, NULL::{kind} AS missing, \
                 ['infinity'::{kind},'-infinity'::{kind},NULL::{kind}] AS xs, \
                 {{'at':'infinity'::{kind}}} AS st, \
                 MAP(['at'],['-infinity'::{kind}]) AS m, \
                 ['infinity'::{kind}]::{kind}[1] AS fixed"
            );
            let (_, rows) = run_statement(&session, &sql, &select_only(), true).unwrap();
            let row = &rows[0];
            assert_eq!(row["pos"], serde_json::json!("infinity"), "{kind}");
            assert_eq!(row["neg"], serde_json::json!("-infinity"), "{kind}");
            assert!(row["missing"].is_null());
            assert_eq!(
                row["xs"],
                serde_json::json!(["infinity", "-infinity", null])
            );
            assert_eq!(row["st"], serde_json::json!({"at":"infinity"}));
            assert_eq!(
                row["m"],
                serde_json::json!([{"key":"at","value":"-infinity"}])
            );
            assert_eq!(row["fixed"], serde_json::json!(["infinity"]));
        }
    }

    #[test]
    fn test_typed_timestamp_range_errors_propagate_through_nested_values_and_requests() {
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        for expression in [
            "TIMESTAMP '294000-01-01'",
            "[TIMESTAMP '294000-01-01']",
            "[TIMESTAMP '294000-01-01']::TIMESTAMP[1]",
            "{'at':TIMESTAMP '294000-01-01'}",
            "MAP(['at'],[TIMESTAMP '294000-01-01'])",
        ] {
            let error = run_statement(
                &session,
                &format!("SELECT {expression} AS ts"),
                &select_only(),
                true,
            )
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("outside the supported datetime range"),
                "{expression}: {error}"
            );
        }
        let (_, rows) = run_statement(
            &session,
            "SELECT TIMESTAMP '262000-01-01' AS ts",
            &select_only(),
            true,
        )
        .unwrap();
        assert_eq!(rows[0]["ts"], serde_json::json!("+262000-01-01T00:00:00"));
        let (_, rows) = run_statement(
            &session,
            "SELECT TIMESTAMP '294000-01-01' AS ts",
            &select_only(),
            false,
        )
        .unwrap();
        assert_eq!(
            rows[0]["ts"],
            serde_json::json!("[Timestamp(Microsecond, None)]")
        );

        if !request_extensions() {
            return;
        }
        for followup in [false, true] {
            let request = serde_json::from_value(serde_json::json!({
                "sql":if followup {"SELECT 1"} else {"SELECT TIMESTAMP '294000-01-01'"},
                "followup_sql":if followup {Some("SELECT TIMESTAMP '294000-01-01'")} else {None},
                "typed_values":true,
                "s3_endpoint":"http://localhost:4566",
            }))
            .unwrap();
            let error = execute_query_returning(request).err().unwrap();
            assert!(
                error
                    .to_string()
                    .contains("outside the supported datetime range"),
                "{error}"
            );
        }
    }

    #[test]
    fn test_duplicate_anonymous_column_metadata_remains_available_to_consumers() {
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        // These are the translated shapes of the BigQuery duplicate-anonymous-column cases.
        for sql in [
            "SELECT 1 + 1 AS \"$col1\", * FROM (SELECT 2 + 2 AS \"$col1\")",
            "SELECT * FROM (SELECT 1 + 1 AS \"$col1\") a, (SELECT 2 + 2 AS \"$col1\") b",
        ] {
            let (columns, rows) = run_statement(&session, sql, &select_only(), true).unwrap();
            assert_eq!(columns[0].name, "$col1");
            assert_eq!(columns[1].name, "$col1");
            assert_eq!(columns[0].json_key(), "$col1");
            assert_eq!(columns[1].json_key(), "$col1_1");
            assert_eq!(rows[0]["$col1"], serde_json::json!(2));
            assert_eq!(rows[0]["$col1_1"], serde_json::json!(4));
            let metadata = serde_json::to_value(&columns).unwrap();
            assert!(metadata[0].get("row_key").is_none());
            assert_eq!(metadata[1]["name"], "$col1");
            assert_eq!(metadata[1]["row_key"], "$col1_1");
        }
    }

    /// Match the existing request tests: run when extensions are available, skip otherwise
    /// ([`extension_unavailable`]).
    fn request_extensions() -> bool {
        static INSTALLED: std::sync::OnceLock<Result<(), String>> = std::sync::OnceLock::new();
        match INSTALLED.get_or_init(|| preflight().map_err(|error| error.to_string())) {
            Ok(()) => true,
            Err(error) => {
                extension_unavailable("httpfs", error);
                false
            }
        }
    }

    #[test]
    fn test_typed_timestamp_finite_values_at_each_precision() {
        use duckdb::arrow::array::{
            TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
            TimestampSecondArray,
        };
        let arrays: Vec<(Box<dyn ArrowArray>, &str, &str)> = vec![
            (
                Box::new(TimestampSecondArray::from(vec![-1, 1])),
                "1969-12-31T23:59:59",
                "1970-01-01T00:00:01",
            ),
            (
                Box::new(TimestampMillisecondArray::from(vec![-1, 1])),
                "1969-12-31T23:59:59.999",
                "1970-01-01T00:00:00.001",
            ),
            (
                Box::new(TimestampMicrosecondArray::from(vec![-1, 1])),
                "1969-12-31T23:59:59.999999",
                "1970-01-01T00:00:00.000001",
            ),
            (
                Box::new(TimestampNanosecondArray::from(vec![-1, 1])),
                "1969-12-31T23:59:59.999999999",
                "1970-01-01T00:00:00.000000001",
            ),
        ];
        for (array, negative, positive) in arrays {
            assert_eq!(
                arrow_value_to_typed_json(array.as_ref(), 0).unwrap(),
                serde_json::json!(negative)
            );
            assert_eq!(
                arrow_value_to_typed_json(array.as_ref(), 1).unwrap(),
                serde_json::json!(positive)
            );
        }
        let outside: Vec<Box<dyn ArrowArray>> = vec![
            Box::new(TimestampSecondArray::from(vec![
                i64::MAX - 1,
                -i64::MAX + 1,
            ])),
            Box::new(TimestampMillisecondArray::from(vec![
                i64::MAX - 1,
                -i64::MAX + 1,
            ])),
            Box::new(TimestampMicrosecondArray::from(vec![
                i64::MAX - 1,
                -i64::MAX + 1,
            ])),
        ];
        for array in outside {
            for index in 0..2 {
                let error = arrow_value_to_typed_json(array.as_ref(), index).unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains("outside the supported datetime range")
                );
            }
        }
        // Nanoseconds fit within chrono's range even at the finite limits next to the sentinels.
        let nanos = TimestampNanosecondArray::from(vec![i64::MAX - 1, -i64::MAX + 1]);
        assert_eq!(
            arrow_value_to_typed_json(&nanos, 0).unwrap(),
            serde_json::json!("2262-04-11T23:47:16.854775806")
        );
        assert_eq!(
            arrow_value_to_typed_json(&nanos, 1).unwrap(),
            serde_json::json!("1677-09-21T00:12:43.145224194")
        );
    }

    #[test]
    fn test_ip_to_string_formats_ipv4_and_ipv6() {
        let conn = open_conn().unwrap();
        let (ipv4, ipv6): (String, String) = conn
            .query_row(
                "SELECT
                    ip_to_string(ip_from_string('123.123.123.123')),
                    ip_to_string(safe_ip_from_string('1111:1111:1111:1111::'))",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();

        assert_eq!(ipv4, "123.123.123.123");
        assert_eq!(ipv6, "1111:1111:1111:1111::");
    }

    #[test]
    fn test_net_functions_require_raw_ip_bytes_and_accept_int64_prefixes() {
        let conn = open_conn().unwrap();
        let (address, truncated): (String, Vec<u8>) = conn
            .query_row(
                "SELECT ip_to_string(FROM_HEX('01020304')), ip_trunc(FROM_HEX('ffff1234'), 16::BIGINT)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();

        assert_eq!(address, "1.2.3.4");
        assert_eq!(truncated, vec![0xff, 0xff, 0, 0]);
        assert!(
            conn.query_row("SELECT ip_to_string(CAST('AQIDBA==' AS BLOB))", [], |_| Ok(
                ()
            ))
            .is_err()
        );
    }

    #[test]
    fn test_followup_sees_the_changes_of_the_first_statement() {
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        session
            .execute_batch(
                "CREATE TABLE t AS SELECT * FROM (VALUES (1, 'a'), (2, 'b')) v(id, name);",
            )
            .unwrap();
        let allowed = vec!["UPDATE".to_string(), "SELECT".to_string()];
        let (columns, rows) = run_statement(
            &session,
            "UPDATE t SET name = 'x' WHERE id = 2",
            &allowed,
            true,
        )
        .unwrap();
        assert_eq!(columns[0].name, "Count");
        assert_eq!(rows[0]["Count"], serde_json::json!(1));

        let (columns, rows) =
            run_statement(&session, "SELECT * FROM t ORDER BY id", &allowed, true).unwrap();
        assert_eq!(columns.len(), 2);
        assert_eq!(rows[1]["name"], serde_json::json!("x"));
    }

    #[test]
    fn test_arrow_ipc_messages_round_trip() {
        use duckdb::arrow::datatypes::DataType as DT;
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        session.execute_batch("SET TimeZone = 'UTC';").unwrap();
        let (columns, arrow) = run_statement_arrow(
            &session,
            "SELECT * FROM (VALUES (1::BIGINT, 'a', TIMESTAMPTZ '2024-01-02 03:04:05+00'), \
             (2, 'b', NULL)) v(id, name, ts)",
            &select_only(),
        )
        .unwrap();
        assert_eq!(columns.len(), 3);
        assert_eq!(arrow.batches.iter().map(|b| b.row_count).sum::<usize>(), 2);
        // Every message is an encapsulated IPC message: continuation marker, then metadata length.
        let schema = decode_base64(&arrow.schema);
        assert_eq!(&schema[0..4], &[0xFF, 0xFF, 0xFF, 0xFF]);
        let parsed = arrow_ipc::convert::try_schema_from_ipc_buffer(&schema).unwrap();
        assert_eq!(parsed.field(0).data_type(), &DT::Int64);
        assert_eq!(
            parsed.field(2).data_type(),
            &DT::Timestamp(
                duckdb::arrow::datatypes::TimeUnit::Microsecond,
                Some("UTC".into())
            )
        );
        let batch = decode_base64(&arrow.batches[0].data);
        assert_eq!(&batch[0..4], &[0xFF, 0xFF, 0xFF, 0xFF]);
    }

    fn decode_base64(text: &str) -> Vec<u8> {
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = Vec::new();
        let mut buffer = 0u32;
        let mut bits = 0;
        for byte in text.bytes().filter(|b| *b != b'=') {
            let value = ALPHABET.iter().position(|c| *c == byte).unwrap() as u32;
            buffer = (buffer << 6) | value;
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                out.push((buffer >> bits) as u8);
                buffer &= (1 << bits) - 1;
            }
        }
        out
    }

    /// A session locked down as a request's is, after `setup` ran in its trusted phase.
    struct Locked {
        _egress: Option<Egress>,
        session: Session,
        // Declared after `session`, so the session is closed before its database.
        _conn: Database,
    }

    fn locked(setup: &str) -> Locked {
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        session.execute_batch(setup).unwrap();
        Locked {
            _egress: lock_down(&session, &[], Allowed::default()).unwrap(),
            session,
            _conn: conn,
        }
    }

    /// Skips a test whose extension could not be installed, as without network access, unless
    /// `FLOCI_DUCK_TEST_REQUIRE_EXTENSIONS` is set, as CI sets it: there it fails instead, so the
    /// test cannot pass without running.
    fn extension_unavailable(extension: &str, error: impl std::fmt::Display) {
        if std::env::var_os("FLOCI_DUCK_TEST_REQUIRE_EXTENSIONS").is_some() {
            panic!("{extension} could not be installed: {error}");
        }
        eprintln!("skipped, {extension} is not available: {error}");
    }

    fn types(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    /// Runs `sql` as a request statement of the `allowed` types and returns its error.
    fn failure(locked: &Locked, sql: &str, allowed: &[&str]) -> anyhow::Error {
        match locked.session.prepare_allowed(sql, &types(allowed)) {
            Ok(statement) => statement.execute().expect_err(sql),
            Err(error) => error,
        }
    }

    fn refused(locked: &Locked, sql: &str, allowed: &[&str]) -> String {
        let error = failure(locked, sql, allowed);
        assert!(
            error.downcast_ref::<Refused>().is_some(),
            "{sql} was not refused: {error}"
        );
        error.to_string()
    }

    fn scratch_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("floci-duck-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn test_lockdown_denies_local_files() {
        let dir = scratch_dir("lockdown-files");
        let file = dir.join("secret.csv");
        std::fs::write(&file, "secret\n1\n").unwrap();
        let path = file.to_str().unwrap();
        let locked = locked("");

        for sql in [
            format!("SELECT * FROM read_text('{path}')"),
            format!("SELECT * FROM '{path}'"),
            format!("SELECT * FROM glob('{}/*')", dir.to_str().unwrap()),
        ] {
            let error = failure(&locked, &sql, &["SELECT"]).to_string();
            assert!(
                error.contains("disabled by configuration"),
                "{sql}: {error}"
            );
        }
        let error = failure(
            &locked,
            &format!("COPY (SELECT 1) TO '{}/out.csv'", dir.to_str().unwrap()),
            &["COPY"],
        )
        .to_string();
        assert!(error.contains("disabled by configuration"), "{error}");
        assert!(!dir.join("out.csv").exists());
        // ATTACH never gets as far as the file system check.
        assert_eq!(
            refused(&locked, &format!("ATTACH '{path}.db' AS db"), &["ATTACH"]),
            "ATTACH statements are not allowed in this request"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_lockdown_denies_urls_extensions_and_settings() {
        let locked = locked("");
        for sql in [
            "SELECT * FROM read_text('https://example.com/data.csv')",
            "SELECT * FROM read_csv('http://169.254.169.254/latest/meta-data')",
        ] {
            let error = failure(&locked, sql, &["SELECT"]).to_string();
            assert!(error.contains("disabled"), "{sql}: {error}");
        }
        for sql in ["INSTALL spatial", "LOAD spatial"] {
            let error = failure(&locked, sql, &["LOAD"]).to_string();
            assert!(error.contains("disabled"), "{sql}: {error}");
        }
        for sql in [
            "SET enable_external_access = true",
            "SET s3_endpoint = 'elsewhere.example:9000'",
            "RESET lock_configuration",
        ] {
            let error = failure(&locked, sql, &["SET"]).to_string();
            assert!(
                error.contains("configuration has been locked"),
                "{sql}: {error}"
            );
        }
    }

    #[test]
    fn test_only_one_statement_of_an_allowed_type_runs() {
        let locked = locked("CREATE TABLE t (a INTEGER);");
        assert!(refused(&locked, "SELECT 1; SELECT 2", &["SELECT"]).contains("exactly one"));
        assert!(refused(&locked, "-- nothing", &["SELECT"]).contains("got 0"));
        // A refused statement never runs: the INSERT before the SELECT is not executed either.
        refused(
            &locked,
            "INSERT INTO t VALUES (1); SELECT 1",
            &["SELECT", "INSERT"],
        );
        for (sql, kind) in [
            ("CREATE TABLE u (a INTEGER)", "CREATE"),
            ("ATTACH ':memory:' AS other", "ATTACH"),
            ("INSERT INTO t VALUES (1)", "INSERT"),
            ("SET search_path = 'main'", "SET"),
            ("LOAD icu", "LOAD"),
            ("COPY (SELECT 1) TO 's3://bucket/key.csv'", "COPY"),
            ("EXPLAIN SELECT 1", "EXPLAIN"),
            ("CALL pragma_version()", "CALL"),
        ] {
            let message = refused(&locked, sql, &["SELECT"]);
            assert_eq!(
                message,
                format!("{kind} statements are not allowed in this request")
            );
        }
        let rows = locked
            .session
            .prepare_allowed("SELECT count(*) AS n FROM t", &types(&["select"]))
            .unwrap()
            .query_arrow()
            .unwrap()
            .1;
        assert_eq!(
            arrow_value_to_json(rows[0].column(0).as_ref(), 0),
            serde_json::json!(0)
        );
    }

    #[test]
    fn test_merge_into_is_named_although_the_c_api_has_no_type_for_it() {
        let locked = locked("CREATE TABLE t (a INTEGER); CREATE TABLE s (a INTEGER);");
        let merge = "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE";
        assert_eq!(
            refused(&locked, merge, &["SELECT"]),
            "MERGE_INTO statements are not allowed in this request"
        );
        locked
            .session
            .prepare_allowed(&format!("-- comment\n{merge}"), &types(&["MERGE_INTO"]))
            .unwrap()
            .execute()
            .unwrap();
        // DuckDB skips an empty statement in front of it.
        locked
            .session
            .prepare_allowed(&format!("; {merge}"), &types(&["MERGE_INTO"]))
            .unwrap()
            .execute()
            .unwrap();
        // The other statement the C API leaves untyped is not taken for a MERGE.
        assert_eq!(
            refused(&locked, "/* MERGE */ UPDATE EXTENSIONS", &["MERGE_INTO"]),
            "INVALID statements are not allowed in this request"
        );
    }

    #[test]
    fn test_statements_that_run_unchecked_sql_are_never_allowed() {
        let locked =
            locked("CREATE TABLE t AS SELECT * FROM range(3) r(a); PREPARE wipe AS DELETE FROM t;");
        let rows = || {
            let (_, batches) = locked
                .session
                .prepare_allowed("SELECT count(*) FROM t", &types(&["SELECT"]))
                .unwrap()
                .query_arrow()
                .unwrap();
            let column = batches[0].column(0);
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0)
        };
        for (sql, kind) in [
            ("ATTACH ':memory:' AS other", "ATTACH"),
            ("EXECUTE wipe", "EXECUTE"),
            ("EXPLAIN ANALYZE DELETE FROM t", "EXPLAIN ANALYZE"),
            ("EXPLAIN ANALYSE DELETE FROM t", "EXPLAIN ANALYZE"),
            ("EXPLAIN (ANALYZE) DELETE FROM t", "EXPLAIN ANALYZE"),
            (
                "/* c */ EXPLAIN -- c\n ANALYZE DELETE FROM t",
                "EXPLAIN ANALYZE",
            ),
        ] {
            assert_eq!(
                refused(&locked, sql, &["ATTACH", "EXECUTE", "EXPLAIN"]),
                format!("{kind} statements are not allowed in this request"),
                "{sql}"
            );
        }
        // A plain EXPLAIN only plans its statement.
        locked
            .session
            .prepare_allowed("EXPLAIN DELETE FROM t", &types(&["EXPLAIN"]))
            .unwrap()
            .query_arrow()
            .unwrap();
        assert_eq!(rows(), 3);
    }

    #[test]
    fn test_a_setup_that_locks_the_configuration_itself_keeps_it_without_urls() {
        // floci-gcp ends its own setup this way: no file or URL left reachable.
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        session
            .execute_batch(
                "CREATE TABLE t AS SELECT 1 AS a; \
                 SET enable_external_access = false; SET lock_configuration = true;",
            )
            .unwrap();
        assert!(
            lock_down(&session, &[], Allowed::default())
                .unwrap()
                .is_none()
        );
        session
            .prepare_allowed("SELECT * FROM t", &types(&["SELECT"]))
            .unwrap()
            .execute()
            .unwrap();
        let error = session
            .prepare_allowed("DELETE FROM t", &types(&["SELECT"]))
            .err()
            .unwrap();
        assert!(error.downcast_ref::<Refused>().is_some(), "{error}");

        // One that leaves external access on gets no further.
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        session
            .execute_batch("SET lock_configuration = true;")
            .unwrap();
        let error = lock_down(&session, &[], Allowed::default()).err().unwrap();
        assert!(error.downcast_ref::<Refused>().is_some(), "{error}");
    }

    #[test]
    fn test_statements_bind_against_the_state_setup_left() {
        let locked = locked(
            "CREATE TEMP TABLE scratch AS SELECT 1 AS a;
             CREATE TEMP MACRO twice(x) AS x * 2;
             CREATE SCHEMA staged;
             CREATE TABLE staged.rows AS SELECT 2 AS b;
             SET search_path = 'staged';",
        );
        let (_, batches) = locked
            .session
            .prepare_allowed(
                "SELECT twice(a) + b AS v FROM scratch, rows",
                &types(&["SELECT"]),
            )
            .unwrap()
            .query_arrow()
            .unwrap();
        assert_eq!(
            arrow_value_to_json(batches[0].column(0).as_ref(), 0),
            serde_json::json!(4)
        );
    }

    #[test]
    fn test_persistent_secrets_cannot_be_created() {
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        let error = session
            .execute_batch("CREATE PERSISTENT SECRET kept (TYPE s3, KEY_ID 'k', SECRET 's')")
            .unwrap_err()
            .to_string();
        assert!(error.contains("ersistent secrets are disabled"), "{error}");
    }

    #[test]
    fn test_requests_are_checked_before_their_sql_runs() {
        // An empty entry in allowed_directories admits every path relative to the working
        // directory, which is `/` in the image.
        for prefixes in [types(&[""]), types(&["http://staging:8080/files/", " "])] {
            let error = check_request(&prefixes, None).unwrap_err();
            assert!(error.downcast_ref::<Refused>().is_some(), "{prefixes:?}");
        }
        let error = check_request(&[], Some("/tmp/out.csv")).unwrap_err();
        assert!(error.downcast_ref::<Refused>().is_some(), "{error}");
        check_request(
            &types(&["http://staging:8080/files/"]),
            Some("s3://b/o.csv"),
        )
        .unwrap();
        let error = failure(
            &locked(""),
            "SELECT * FROM read_text('etc/hostname')",
            &["SELECT"],
        );
        assert!(
            error.to_string().contains("disabled by configuration"),
            "{error}"
        );
    }

    #[test]
    fn test_copy_to_s3_takes_one_query_and_an_s3_path() {
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        let _egress = lock_down(&session, &[], Allowed::default()).unwrap();
        let refusal = copy_to_s3(&session, "SELECT 1", "/tmp/out.csv").unwrap_err();
        assert!(refusal.downcast_ref::<Refused>().is_some());
        let refusal = copy_to_s3(&session, "SELECT 1; SELECT 2", "s3://b/o.csv").unwrap_err();
        assert!(refusal.downcast_ref::<Refused>().is_some());
        // A query that closes the parenthesis itself does not parse on its own.
        assert!(
            copy_to_s3(
                &session,
                "SELECT 1) TO 's3://b/elsewhere.csv' (FORMAT CSV) --",
                "s3://b/o.csv"
            )
            .is_err()
        );
        // Only one COPY runs, whatever the query holds.
        let copy = copy_to_s3(&session, "SELECT 1 AS a", "s3://b/o.csv").unwrap();
        assert!(session.prepare_allowed(&copy, &types(&["COPY"])).is_ok());
    }

    /// Installs and loads httpfs in the trusted phase, or returns false without network access.
    fn httpfs(session: &Session) -> bool {
        match session.execute_batch("INSTALL httpfs; LOAD httpfs;") {
            Ok(()) => true,
            Err(error) => {
                extension_unavailable("httpfs", error);
                false
            }
        }
    }

    #[test]
    fn test_lockdown_keeps_s3_and_the_listed_prefixes() {
        let other = Origin::start(None);
        let origin = Origin::start(Some(format!("http://127.0.0.1:{}/stolen", other.port)));
        let conn = open_conn().unwrap();
        let session = conn.session().unwrap();
        if !httpfs(&session) {
            return;
        }
        let endpoint = format!("http://127.0.0.1:{}", origin.port);
        session
            .execute_batch(&format!(
                "SET s3_endpoint = '{}'; SET s3_use_ssl = false; SET s3_url_style = 'path'; \
                 SET s3_access_key_id = 'k'; SET s3_secret_access_key = 's'; SET http_retries = 0;",
                endpoint_of(&endpoint)
            ))
            .unwrap();
        let prefixes = vec![format!("{endpoint}/staging/")];
        let reach = reachable(&endpoint, false, "path", &prefixes);
        let _egress = lock_down(&session, &prefixes, reach).unwrap();
        let text = |sql: &str| -> anyhow::Result<String> {
            let (_, batches) = session
                .prepare_allowed(sql, &types(&["SELECT"]))?
                .query_arrow()?;
            let column = batches[0].column(0);
            Ok(column
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0)
                .to_string())
        };

        // The S3 endpoint and the listed prefix are reached, through the proxy.
        assert_eq!(
            text("SELECT content FROM read_text('s3://bucket/data.csv')").unwrap(),
            crate::egress::testing::BODY
        );
        assert_eq!(
            text(&format!(
                "SELECT content FROM read_text('{endpoint}/staging/data.csv')"
            ))
            .unwrap(),
            crate::egress::testing::BODY
        );
        session
            .prepare_allowed(
                "COPY (SELECT 1) TO 's3://bucket/out.csv'",
                &types(&["COPY"]),
            )
            .unwrap()
            .execute()
            .unwrap();
        assert!(
            origin
                .requests()
                .iter()
                .any(|head| head.contains("/bucket/out.csv"))
        );

        // An S3 path naming another endpoint in its query string, and a redirect away from the
        // listed prefix, never reach the other host. DuckDB 2.0 reads such a path's query string as
        // part of its key, from the request's own endpoint: each read goes there, for that key.
        let other_endpoint = format!("127.0.0.1:{}", other.port);
        let encoded_endpoint = other_endpoint.replace(':', "%3A");
        for (sql, path) in [
            (
                format!(
                    "SELECT content FROM read_text('s3://latest/meta-data?s3_endpoint={other_endpoint}')"
                ),
                format!("/latest/meta-data%3Fs3_endpoint%3D{encoded_endpoint} "),
            ),
            (
                format!(
                    "SELECT content FROM read_text('s3://bucket/**?s3_endpoint={other_endpoint}&s3_url_style=path')"
                ),
                "/bucket/?".to_string(),
            ),
        ] {
            let before = origin.requests().len();
            let _ = text(&sql);
            let read = origin.requests()[before..].to_vec();
            assert!(!read.is_empty(), "{sql}");
            for head in &read {
                let line = head.lines().next().unwrap_or_default();
                let target = line
                    .split_once(' ')
                    .map(|(_, rest)| rest)
                    .unwrap_or_default();
                assert!(target.starts_with(path.as_str()), "{sql}: {line}");
            }
        }
        let redirect = format!("SELECT content FROM read_text('{endpoint}/staging/redirect')");
        assert!(text(&redirect).is_err(), "{redirect}");
        assert!(other.requests().is_empty(), "{:?}", other.requests());

        // The proxy setting is locked with the rest.
        let error = session
            .prepare_allowed("SET http_proxy = ''", &types(&["SET"]))
            .unwrap()
            .execute()
            .unwrap_err();
        assert!(
            error.to_string().contains("configuration has been locked"),
            "{error}"
        );

        // Another path of the same host is outside the listed prefix.
        let error = text(&format!(
            "SELECT content FROM read_text('{endpoint}/other.csv')"
        ))
        .unwrap_err();
        assert!(
            error.to_string().contains("disabled by configuration"),
            "{error}"
        );

        // A secret would point s3:// at another endpoint: refused even where CREATE is allowed.
        let create = types(&["SELECT", "CREATE"]);
        for sql in [
            "CREATE SECRET s (TYPE s3, KEY_ID 'k', SECRET 's', ENDPOINT 'elsewhere.example:9')",
            "CREATE TEMPORARY SECRET s (TYPE s3, ENDPOINT 'elsewhere.example:9')",
            "CREATE OR REPLACE SECRET s (TYPE s3, ENDPOINT 'elsewhere.example:9')",
            "CREATE SECRET IF NOT EXISTS s (TYPE http, BEARER_TOKEN 't')",
        ] {
            let error = session.prepare_allowed(sql, &create).err().unwrap();
            assert!(error.downcast_ref::<Refused>().is_some(), "{sql}: {error}");
            assert_eq!(
                error.to_string(),
                "CREATE SECRET statements are not allowed in this request"
            );
        }
        for sql in [
            "CREATE TABLE t AS SELECT 1 AS a",
            "CREATE TEMP TABLE u (a INTEGER)",
            "CREATE VIEW v AS SELECT 1 AS a",
            "CREATE MACRO m(x) AS x + 1",
            "CREATE SCHEMA s",
            "CREATE TYPE mood AS ENUM ('ok')",
            "CREATE SEQUENCE q",
            "CREATE INDEX i ON t (a)",
        ] {
            session
                .prepare_allowed(sql, &create)
                .unwrap()
                .execute()
                .unwrap();
        }
    }

    #[test]
    fn test_statement_count_check_reads_no_file() {
        // Extracting statements expands a PRAGMA, and IMPORT DATABASE becomes one that reads
        // schema.sql and load.sql from the directory it names.
        let dir = scratch_dir("import-precheck");
        std::fs::write(dir.join("schema.sql"), "floci_canary_marker oops;").unwrap();
        std::fs::write(dir.join("load.sql"), "").unwrap();
        let sql = format!("IMPORT DATABASE '{}'", dir.to_str().unwrap());
        let check = |error: anyhow::Error| {
            let error = format!("{error:#}");
            assert!(!error.contains("floci_canary_marker"), "{error}");
            assert!(error.contains("disabled by configuration"), "{error}");
        };
        check(
            execute_query_returning(QueryRequest {
                sql: sql.clone(),
                s3_endpoint: "http://127.0.0.1:9".to_string(),
                s3_region: None,
                s3_access_key: None,
                s3_secret_key: None,
                s3_use_ssl: None,
                s3_url_style: None,
                setup_sql: None,
                typed_values: true,
                followup_sql: None,
                arrow_ipc: false,
                allowed_statement_types: types(&["SELECT"]),
                allowed_prefixes: Vec::new(),
                locked_setup_sql: Vec::new(),
            })
            .err()
            .unwrap(),
        );
        check(
            execute_query(ExecuteRequest {
                sql,
                s3_endpoint: "http://127.0.0.1:9".to_string(),
                s3_region: None,
                s3_access_key: None,
                s3_secret_key: None,
                s3_use_ssl: None,
                s3_url_style: None,
                output_s3_path: None,
                setup_sql: None,
                variables: None,
                allowed_statement_types: types(&["SELECT"]),
                allowed_prefixes: Vec::new(),
                locked_setup_sql: Vec::new(),
            })
            .err()
            .unwrap(),
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An Iceberg table whose manifest list names a manifest the store does not hold fails the
    /// request that reads it, with an error naming the manifest, and the process serves the next.
    #[test]
    fn test_a_missing_iceberg_manifest_fails_only_the_request_reading_it() {
        if let Err(error) = preflight() {
            extension_unavailable("httpfs", error);
            return;
        }
        if let Err(error) = open_conn().and_then(|conn| Ok(conn.execute_batch("INSTALL iceberg;")?))
        {
            extension_unavailable("iceberg", error);
            return;
        }
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        // Made by this run alone (create_dir fails on one that exists), so only it is removed.
        let dir = std::env::temp_dir().join(format!(
            "floci-iceberg-missing-{}-{nanos:08x}",
            std::process::id()
        ));
        std::fs::create_dir(&dir).unwrap();
        // The fixture's manifest list names FIXTURE_MISSING/m1.avro. Each run names a directory of
        // its own instead, one of the same length, so the Avro encoding (null codec) holds: it is
        // never made, so the manifest is missing, and nothing outside this run is touched.
        const FIXTURE_MISSING: &[u8] = b"/tmp/floci-duck-missing-manifest";
        let missing = format!(
            "/tmp/floci-duck-missing-{:08x}",
            std::process::id().rotate_left(16) ^ nanos
        );
        assert_eq!(missing.len(), FIXTURE_MISSING.len());
        assert!(
            !std::path::Path::new(&missing).exists(),
            "{missing} must not exist"
        );
        let fixture = include_bytes!("testdata/missing-manifest-list.avro");
        let at = fixture
            .windows(FIXTURE_MISSING.len())
            .position(|window| window == FIXTURE_MISSING)
            .expect("the fixture names its missing manifest's directory");
        let mut list = fixture.to_vec();
        list[at..at + FIXTURE_MISSING.len()].copy_from_slice(missing.as_bytes());
        let manifest_list = dir.join("snap-1.avro");
        std::fs::write(&manifest_list, list).unwrap();
        let metadata = dir.join("v1.metadata.json");
        std::fs::write(
            &metadata,
            serde_json::json!({
                "format-version": 2, "table-uuid": "00000000-0000-0000-0000-000000000000",
                "location": dir.to_str().unwrap(), "last-sequence-number": 1, "last-updated-ms": 0,
                "last-column-id": 1, "current-schema-id": 0,
                "schemas": [{"type": "struct", "schema-id": 0,
                    "fields": [{"id": 1, "name": "id", "required": false, "type": "long"}]}],
                "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}],
                "last-partition-id": 999, "default-sort-order-id": 0,
                "sort-orders": [{"order-id": 0, "fields": []}], "properties": {},
                "current-snapshot-id": 1,
                "snapshots": [{"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 0,
                    "summary": {"operation": "append"},
                    "manifest-list": manifest_list.to_str().unwrap(), "schema-id": 0}],
                "snapshot-log": [], "metadata-log": []
            })
            .to_string(),
        )
        .unwrap();
        let request = |sql: &str, setup: &str| QueryRequest {
            sql: sql.to_string(),
            s3_endpoint: "http://127.0.0.1:9".to_string(),
            s3_region: None,
            s3_access_key: None,
            s3_secret_key: None,
            s3_use_ssl: None,
            s3_url_style: None,
            setup_sql: Some(setup.to_string()),
            typed_values: true,
            followup_sql: None,
            arrow_ipc: false,
            allowed_statement_types: types(&["SELECT"]),
            allowed_prefixes: vec![format!("{}/", dir.to_str().unwrap()), format!("{missing}/")],
            locked_setup_sql: Vec::new(),
        };
        let error = execute_query_returning(request(
            "SELECT id FROM t",
            &format!(
                "LOAD iceberg; CREATE VIEW t AS SELECT * FROM iceberg_scan('{}');",
                metadata.to_str().unwrap()
            ),
        ))
        .err()
        .expect("a table whose manifest is missing cannot be read");
        assert!(format!("{error:#}").contains("m1.avro"), "{error:#}");
        let output = execute_query_returning(request("SELECT 1 AS one", "")).unwrap();
        assert_eq!(output.rows[0]["one"], serde_json::json!(1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_requests_run_setup_before_the_lockdown() {
        if let Err(error) = preflight() {
            extension_unavailable("httpfs", error);
            return;
        }
        let request = |sql: &str, setup: &str, allowed: &[&str]| QueryRequest {
            sql: sql.to_string(),
            s3_endpoint: "http://127.0.0.1:9".to_string(),
            s3_region: None,
            s3_access_key: None,
            s3_secret_key: None,
            s3_use_ssl: None,
            s3_url_style: None,
            setup_sql: Some(setup.to_string()),
            typed_values: true,
            followup_sql: Some("SELECT count(*) AS n FROM t".to_string()),
            arrow_ipc: false,
            allowed_statement_types: types(allowed),
            allowed_prefixes: Vec::new(),
            locked_setup_sql: Vec::new(),
        };
        let output = execute_query_returning(request(
            "DELETE FROM t WHERE x = 0",
            "CREATE TABLE t AS SELECT * FROM range(3) r(x);",
            &["DELETE", "SELECT"],
        ))
        .unwrap();
        assert_eq!(output.followup.unwrap().rows[0]["n"], serde_json::json!(2));

        let error = execute_query_returning(request(
            "SET lock_configuration = false",
            "CREATE TABLE t AS SELECT 1 AS x;",
            &["SELECT"],
        ))
        .err()
        .unwrap();
        assert!(error.downcast_ref::<Refused>().is_some(), "{error}");
        // The follow-up is held to the same types as the query.
        let mut followup = request("SELECT 1", "CREATE TABLE t AS SELECT 1 AS x;", &["SELECT"]);
        followup.followup_sql = Some("DELETE FROM t".to_string());
        let error = execute_query_returning(followup).err().unwrap();
        assert!(error.downcast_ref::<Refused>().is_some(), "{error}");

        // A setup that locks the configuration itself, as floci-gcp's does, keeps its own lock.
        let output = execute_query_returning(request(
            "SELECT x FROM t",
            "CREATE TABLE t AS SELECT 1 AS x; SET enable_external_access = false; \
             SET lock_configuration = true;",
            &["SELECT"],
        ))
        .unwrap();
        assert_eq!(output.rows[0]["x"], serde_json::json!(1));

        // Refusals that need no binding come before setup_sql, which here would fail otherwise.
        let failing_setup = "SELECT * FROM missing_table;";
        let mut several = vec![
            request("SELECT 1; SELECT 2", failing_setup, &["SELECT"]),
            request("SELECT 1", failing_setup, &["SELECT"]),
            request("SELECT 1", failing_setup, &["SELECT"]),
        ];
        several[1].followup_sql = Some("SELECT 1; SELECT 2".to_string());
        several[2].allowed_prefixes = types(&[""]);
        for request in several {
            let error = execute_query_returning(request).err().unwrap();
            assert!(error.downcast_ref::<Refused>().is_some(), "{error}");
        }
        let error = execute_query(ExecuteRequest {
            sql: "SELECT 1".to_string(),
            s3_endpoint: "http://127.0.0.1:9".to_string(),
            s3_region: None,
            s3_access_key: None,
            s3_secret_key: None,
            s3_use_ssl: None,
            s3_url_style: None,
            output_s3_path: Some("/tmp/out.csv".to_string()),
            setup_sql: Some(failing_setup.to_string()),
            variables: None,
            allowed_statement_types: types(&["SELECT"]),
            allowed_prefixes: Vec::new(),
            locked_setup_sql: Vec::new(),
        })
        .err()
        .unwrap();
        assert!(error.downcast_ref::<Refused>().is_some(), "{error}");
    }

    #[test]
    fn test_base64() {
        assert_eq!(base64_value(b""), serde_json::json!(""));
        assert_eq!(base64_value(b"f"), serde_json::json!("Zg=="));
        assert_eq!(base64_value(b"fo"), serde_json::json!("Zm8="));
        assert_eq!(base64_value(b"foo"), serde_json::json!("Zm9v"));
    }

    #[test]
    fn test_zoned_timestamp_alias_names_round_trip() {
        for (zone, alias) in [
            ("Asia/Tokyo", "tstz_Asia_sTokyo"),
            ("UTC", "tstz_UTC"),
            (
                "America/Argentina/Buenos_Aires",
                "tstz_America_sArgentina_sBuenos__Aires",
            ),
            ("America/Port-au-Prince", "tstz_America_sPort_mau_mPrince"),
            ("Etc/GMT+9", "tstz_Etc_sGMT_p9"),
            ("Etc/GMT-14", "tstz_Etc_sGMT_m14"),
            ("+09:00", "tstz__p09_c00"),
            ("-05:45", "tstz__m05_c45"),
            ("a.b c", "tstz_a_x2eb_x20c"),
        ] {
            assert_eq!(zoned_timestamp_alias(zone), alias);
            assert_eq!(zoned_timestamp_zone(alias).as_deref(), Some(zone));
        }
        // Type names are matched without regard to case, so the fixed parts decode in either case
        // and the letters of the zone come back as written.
        assert_eq!(
            zoned_timestamp_zone("TSTZ_ASIA_STOKYO").as_deref(),
            Some("ASIA/TOKYO")
        );
        assert_eq!(zoned_timestamp_zone("tstz_a_X2Eb").as_deref(), Some("a.b"));
        for not_an_alias in [
            "tstz_",
            "tstz",
            "tstz_Asia_",
            "tstz_Asia_zTokyo",
            "tstz_a_x2",
            "tstz_a_xzz",
            "tstz_a_xff",
            // A character with a spelling of its own has only that one.
            "tstz_a_x2fb",
            "tstz_a_x41",
            "tstz_a_x5fb",
            "tstz_Asia/Tokyo",
            "timestamptz_Asia_sTokyo",
        ] {
            assert_eq!(zoned_timestamp_zone(not_an_alias), None, "{not_an_alias}");
        }
    }

    #[test]
    fn test_zoned_timestamp_alias_names_cover_every_icu_zone() {
        let conn = open_conn().unwrap();
        // Installed here too: on a machine that has never run the sidecar no one else has yet.
        conn.execute_batch("INSTALL icu; LOAD icu;").unwrap();
        let zones: Vec<String> = conn
            .prepare("SELECT name FROM pg_timezone_names()")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(zones.len() > 400, "{} zones", zones.len());
        for zone in &zones {
            let alias = zoned_timestamp_alias(zone);
            assert!(
                alias
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
                "{alias}"
            );
            assert_eq!(zoned_timestamp_zone(&alias).as_deref(), Some(zone.as_str()));
            assert_eq!(zoned_timestamp_aliases_in(&[&alias]), vec![alias]);
        }
    }

    #[test]
    fn test_zoned_timestamp_aliases_are_found_in_sql() {
        assert_eq!(
            zoned_timestamp_aliases_in(&[
                "SELECT CAST(a AS tstz_Asia_sTokyo), b::\"tstz__p05_c45\", tstz_not_an_alias",
                "",
                "SELECT CAST(c AS TSTZ_asia_stokyo), CAST(d AS tstz_UTC), x.tstz_, mytstz_UTC2",
            ]),
            vec!["tstz_Asia_sTokyo", "tstz__p05_c45", "tstz_UTC"]
        );
        assert!(
            zoned_timestamp_aliases_in(&["SELECT TIMESTAMPTZ '2026-12-02 08:22:50+00'"]).is_empty()
        );
        // A statement without the prefix names nothing; the prefix is found in any case.
        assert_eq!(
            zoned_timestamp_aliases_in(&["SELECT tstz", "SELECT 1", "SELECT x::TsTz_UTC"]),
            vec!["tstz_UTC"]
        );
        // The words are read from the one that holds the first prefix: it is taken whole, and
        // what follows a character of several bytes is still found.
        assert_eq!(
            zoned_timestamp_aliases_in(&["SELECT my_tstz_UTC, 'é'::tstz_Asia_sTokyo, étstz_UTC"]),
            vec!["tstz_Asia_sTokyo", "tstz_UTC"]
        );
    }

    const ZONED_INSTANT: &str = "TIMESTAMPTZ '2026-12-02 08:22:50.946+00'";
    const ZONED_TOKYO: &str = "CAST(TIMESTAMPTZ '2026-12-02 08:22:50.946+00' AS tstz_Asia_sTokyo)";
    const ZONED_KATHMANDU: &str = "CAST(TIMESTAMPTZ '2026-12-02 08:22:50.946+00' AS tstz__p05_c45)";

    /// A connection with the two aliases the constants above name, as a request naming them gets.
    fn zoned_conn() -> Database {
        let conn = open_conn().unwrap();
        conn.register_zoned_timestamps(&[ZONED_TOKYO, ZONED_KATHMANDU])
            .unwrap();
        conn.execute_batch("SET TimeZone = 'UTC';").unwrap();
        conn
    }

    fn zoned_error(conn: &Connection, sql: &str) -> String {
        conn.prepare(sql)
            .and_then(|mut stmt| stmt.query_row([], |row| row.get::<_, String>(0)))
            .expect_err(sql)
            .to_string()
    }

    fn zoned_text(conn: &Connection, sql: &str) -> String {
        conn.prepare(sql)
            .and_then(|mut stmt| stmt.query_row([], |row| row.get::<_, String>(0)))
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    }

    /// A query request whose `locked_setup_sql` holds `locked` and whose `setup_sql` holds `setup`.
    fn locked_setup_request(sql: &str, setup: Option<&str>, locked: &[&str]) -> QueryRequest {
        QueryRequest {
            sql: sql.to_string(),
            s3_endpoint: "http://127.0.0.1:9".to_string(),
            s3_region: None,
            s3_access_key: None,
            s3_secret_key: None,
            s3_use_ssl: None,
            s3_url_style: None,
            setup_sql: setup.map(str::to_string),
            typed_values: true,
            followup_sql: None,
            arrow_ipc: false,
            allowed_statement_types: types(&["SELECT"]),
            allowed_prefixes: Vec::new(),
            locked_setup_sql: locked.iter().map(|view| view.to_string()).collect(),
        }
    }

    /// A listener on 127.0.0.1 that counts the connections it accepts until it is dropped.
    struct CountingListener {
        port: u16,
        accepted: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    impl CountingListener {
        fn start() -> CountingListener {
            let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
            let port = listener.local_addr().unwrap().port();
            let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counted = accepted.clone();
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    drop(stream);
                }
            });
            CountingListener { port, accepted }
        }

        fn accepted(&self) -> usize {
            std::thread::sleep(std::time::Duration::from_millis(200));
            self.accepted.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    #[test]
    fn test_a_locked_setup_view_binds_its_reads_under_the_lockdown() {
        if let Err(error) = preflight() {
            extension_unavailable("httpfs", error);
            return;
        }
        let view = |port: u16| {
            format!(
                "CREATE VIEW remote AS SELECT * FROM read_csv('http://127.0.0.1:{port}/data.csv')"
            )
        };
        let locked = CountingListener::start();
        let error = execute_query_returning(locked_setup_request(
            "SELECT 1 AS one",
            None,
            &[&view(locked.port)],
        ))
        .err()
        .expect("a view reading a host the request may not reach is refused");
        assert_eq!(locked.accepted(), 0, "{error:#}");

        // The same view in setup_sql binds before the lockdown, and reaches the listener.
        let open = CountingListener::start();
        let _ = execute_query_returning(locked_setup_request(
            "SELECT 1 AS one",
            Some(&format!("{};", view(open.port))),
            &[],
        ));
        assert!(open.accepted() > 0);
    }

    /// An Iceberg table's metadata, readable under a listed prefix, naming its manifest list on a
    /// host the request may not reach. Its view, defined in `locked_setup_sql`, is read under the
    /// lockdown, which refuses the manifest list before anything reaches that host; with the host
    /// listed, the same read reaches it. (Since DuckDB 2.0, `iceberg_scan` reads the manifest list
    /// when the view is read, not when it binds.)
    #[test]
    fn test_a_locked_setup_iceberg_view_reads_its_manifest_list_under_the_lockdown() {
        if let Err(error) = preflight() {
            extension_unavailable("httpfs", error);
            return;
        }
        if let Err(error) = open_conn().and_then(|conn| Ok(conn.execute_batch("INSTALL iceberg;")?))
        {
            extension_unavailable("iceberg", error);
            return;
        }
        let metadata = |dir: &std::path::Path, port: u16| {
            let path = dir.join("v1.metadata.json");
            let manifest_list = format!("http://127.0.0.1:{port}/t/metadata/snap-1.avro");
            std::fs::write(
                &path,
                serde_json::json!({
                    "format-version": 2, "table-uuid": "00000000-0000-0000-0000-000000000000",
                    "location": dir.to_str().unwrap(), "last-sequence-number": 1,
                    "last-updated-ms": 0, "last-column-id": 1, "current-schema-id": 0,
                    "schemas": [{"type": "struct", "schema-id": 0,
                        "fields": [{"id": 1, "name": "id", "required": false, "type": "long"}]}],
                    "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}],
                    "last-partition-id": 999, "default-sort-order-id": 0,
                    "sort-orders": [{"order-id": 0, "fields": []}], "properties": {},
                    "current-snapshot-id": 1,
                    "snapshots": [{"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 0,
                        "summary": {"operation": "append"}, "manifest-list": manifest_list,
                        "schema-id": 0}],
                    "snapshot-log": [], "metadata-log": []
                })
                .to_string(),
            )
            .unwrap();
            path.to_str().unwrap().to_string()
        };
        let request = |dir: &std::path::Path, path: &str, also_allowed: Option<String>| {
            let mut request = locked_setup_request("SELECT count(*) AS n FROM t", None, &[]);
            request.setup_sql = Some("LOAD iceberg;".to_string());
            request.locked_setup_sql = vec![format!(
                "CREATE VIEW t AS SELECT * FROM iceberg_scan('{path}')"
            )];
            request.allowed_prefixes = vec![format!("{}/", dir.to_str().unwrap())];
            request.allowed_prefixes.extend(also_allowed);
            request
        };

        let locked_dir =
            std::env::temp_dir().join(format!("floci-locked-iceberg-{}", std::process::id()));
        std::fs::create_dir_all(&locked_dir).unwrap();
        let locked = CountingListener::start();
        let path = metadata(&locked_dir, locked.port);
        let outcome = execute_query_returning(request(&locked_dir, &path, None));
        assert!(outcome.is_err(), "the view's manifest list was read");
        assert_eq!(locked.accepted(), 0, "{:#}", outcome.err().unwrap());

        let open_dir =
            std::env::temp_dir().join(format!("floci-open-iceberg-{}", std::process::id()));
        std::fs::create_dir_all(&open_dir).unwrap();
        let open = CountingListener::start();
        let path = metadata(&open_dir, open.port);
        let _ = execute_query_returning(request(
            &open_dir,
            &path,
            Some(format!("http://127.0.0.1:{}/t/", open.port)),
        ));
        assert!(open.accepted() > 0, "the listed host was not reached");
        let _ = std::fs::remove_dir_all(&locked_dir);
        let _ = std::fs::remove_dir_all(&open_dir);
    }

    #[test]
    fn test_a_locked_setup_view_is_read_by_the_request() {
        if let Err(error) = preflight() {
            extension_unavailable("httpfs", error);
            return;
        }
        let output = execute_query_returning(locked_setup_request(
            "SELECT x FROM answers ORDER BY x",
            Some("CREATE SCHEMA s;"),
            &[
                "CREATE VIEW s.answers AS SELECT 42 AS x",
                "/* a comment */ CREATE OR REPLACE VIEW answers AS SELECT x FROM s.answers",
            ],
        ))
        .unwrap();
        assert_eq!(output.rows.len(), 1);
        assert_eq!(output.rows[0]["x"], serde_json::json!(42));
    }

    #[test]
    fn test_locked_setup_runs_view_definitions_alone() {
        if let Err(error) = preflight() {
            extension_unavailable("httpfs", error);
            return;
        }
        for statement in [
            "CREATE SECRET s (TYPE s3, KEY_ID 'k', SECRET 's', ENDPOINT '127.0.0.1:1')",
            "CREATE OR REPLACE SECRET s (TYPE s3)",
            "COPY (SELECT 1) TO 's3://bucket/key.csv'",
            "INSERT INTO t VALUES (1)",
            "ATTACH ':memory:' AS other",
            "LOAD httpfs",
            "INSTALL httpfs",
            "SET enable_external_access = true",
            "RESET lock_configuration",
            "PRAGMA version",
            "CALL pragma_version()",
            "CREATE TABLE t2 AS SELECT 1 AS x",
            "CREATE MACRO m() AS TABLE SELECT 1",
            "CREATE TEMP VIEW v AS SELECT 1",
            "SELECT 1",
        ] {
            let error = execute_query_returning(locked_setup_request(
                "SELECT 1 AS one",
                Some("CREATE TABLE t (x INTEGER);"),
                &[statement],
            ))
            .err()
            .unwrap_or_else(|| panic!("{statement} ran"));
            assert!(
                format!("{error:#}").contains(LOCKED_SETUP_ONLY_VIEWS),
                "{statement}: {error:#}"
            );
        }
        // An entry is one statement, a view and something else after it included.
        let error = execute_query_returning(locked_setup_request(
            "SELECT 1 AS one",
            None,
            &["CREATE VIEW v AS SELECT 1; CREATE SECRET s (TYPE s3)"],
        ))
        .err()
        .expect("two statements in one entry are refused");
        assert!(
            format!("{error:#}").contains("exactly one SQL statement"),
            "{error:#}"
        );
    }

    #[test]
    fn test_zoned_timestamp_alias_reaches_a_locked_down_request() {
        if let Err(error) = preflight() {
            extension_unavailable("httpfs", error);
            return;
        }
        // The alias is named in the setup, the query and the follow-up, and each runs on the
        // request's session: the query and the follow-up after it is locked down.
        let output = execute_query_returning(QueryRequest {
            sql: "SELECT v + INTERVAL 1 DAY AS next, CAST(v AS tstz__p05_c45) AS other \
                  FROM zoned_view"
                .to_string(),
            s3_endpoint: "http://127.0.0.1:9".to_string(),
            s3_region: None,
            s3_access_key: None,
            s3_secret_key: None,
            s3_use_ssl: None,
            s3_url_style: None,
            setup_sql: Some(format!(
                "SET TimeZone = 'UTC'; CREATE VIEW zoned_view AS SELECT {ZONED_TOKYO} AS v;"
            )),
            typed_values: false,
            followup_sql: Some("SELECT CAST(v AS tstz_UTC) AS utc FROM zoned_view".to_string()),
            arrow_ipc: false,
            allowed_statement_types: vec!["SELECT".to_string()],
            allowed_prefixes: Vec::new(),
            locked_setup_sql: Vec::new(),
        })
        .unwrap();
        let type_names = |columns: &[Column]| -> Vec<String> {
            columns.iter().map(|c| c.type_name.clone()).collect()
        };
        // Arithmetic needs ICU, loaded before the lockdown, and gives the base type.
        assert_eq!(
            type_names(&output.columns),
            vec!["TIMESTAMP WITH TIME ZONE", "tstz__p05_c45"]
        );
        assert_eq!(output.rows.len(), 1);
        assert_eq!(
            type_names(&output.followup.unwrap().columns),
            vec!["tstz_UTC"]
        );
    }

    #[test]
    fn test_zoned_timestamp_alias_is_the_reported_type() {
        let conn = zoned_conn();
        let t = ZONED_TOKYO;
        for (expression, expected) in [
            (t.to_string(), "tstz_Asia_sTokyo"),
            (ZONED_KATHMANDU.to_string(), "tstz__p05_c45"),
            // Type names are case-insensitive and the registered spelling is the one reported.
            (
                format!("CAST({ZONED_INSTANT} AS TSTZ_ASIA_STOKYO)"),
                "tstz_Asia_sTokyo",
            ),
            (
                format!("{ZONED_INSTANT}::\"tstz_Asia_sTokyo\""),
                "tstz_Asia_sTokyo",
            ),
            (
                "CAST(TIMESTAMP '2026-12-02 08:22:50' AS tstz_Asia_sTokyo)".to_string(),
                "tstz_Asia_sTokyo",
            ),
            (
                "CAST('2026-12-02 08:22:50+00' AS tstz_Asia_sTokyo)".to_string(),
                "tstz_Asia_sTokyo",
            ),
            (
                "CAST(NULL AS tstz_Asia_sTokyo)".to_string(),
                "tstz_Asia_sTokyo",
            ),
            (format!("COALESCE(NULL, {t})"), "tstz_Asia_sTokyo"),
            (
                format!("COALESCE({t}, {ZONED_INSTANT})"),
                "tstz_Asia_sTokyo",
            ),
            (format!("greatest({t}, {t})"), "tstz_Asia_sTokyo"),
            (format!("[{t}]"), "tstz_Asia_sTokyo[]"),
            (format!("{{'at': {t}}}"), "STRUCT(\"at\" tstz_Asia_sTokyo)"),
            // The base type takes the zone away again, and so does arithmetic.
            (
                format!("CAST({t} AS TIMESTAMPTZ)"),
                "TIMESTAMP WITH TIME ZONE",
            ),
            (format!("{t} + INTERVAL 1 DAY"), "TIMESTAMP WITH TIME ZONE"),
            (
                format!("date_trunc('hour', {t})"),
                "TIMESTAMP WITH TIME ZONE",
            ),
        ] {
            assert_eq!(
                zoned_text(&conn, &format!("SELECT typeof({expression})")),
                expected,
                "typeof({expression})"
            );
            assert_eq!(
                zoned_text(
                    &conn,
                    &format!("SELECT column_type FROM (DESCRIBE SELECT {expression} AS v)")
                ),
                expected,
                "DESCRIBE {expression}"
            );
        }
    }

    #[test]
    fn test_zoned_timestamp_alias_survives_the_query() {
        let conn = zoned_conn();
        let t = ZONED_TOKYO;
        let source = format!("(SELECT {t} AS v UNION ALL SELECT {t} + INTERVAL 1 HOUR)");
        for (label, sql) in [
            (
                "cte",
                format!("WITH c AS (SELECT {t} AS v) SELECT typeof(v) FROM c"),
            ),
            (
                "nested cte",
                format!(
                    "WITH c AS (SELECT {t} AS v), d AS (SELECT v FROM c) SELECT typeof(v) FROM d"
                ),
            ),
            (
                "subquery",
                format!("SELECT typeof(v) FROM (SELECT v FROM (SELECT {t} AS v))"),
            ),
            (
                "scalar subquery",
                format!("SELECT typeof((SELECT v FROM (SELECT {t} AS v)))"),
            ),
            (
                "coalesce",
                format!("SELECT typeof(COALESCE(v, v)) FROM (SELECT {t} AS v)"),
            ),
            (
                "max",
                format!("SELECT typeof(max(v)) FROM (SELECT {t} AS v)"),
            ),
            (
                "min",
                format!("SELECT typeof(min(v)) FROM (SELECT {t} AS v)"),
            ),
            (
                "any_value",
                format!("SELECT typeof(any_value(v)) FROM (SELECT {t} AS v)"),
            ),
            (
                "lag",
                format!("SELECT typeof(lag(v) OVER ()) FROM (SELECT {t} AS v)"),
            ),
            (
                "max over",
                format!("SELECT typeof(max(v) OVER (ORDER BY v)) FROM (SELECT {t} AS v)"),
            ),
            (
                "union all",
                format!("SELECT typeof(v) FROM (SELECT {t} AS v UNION ALL SELECT {t}) LIMIT 1"),
            ),
            (
                "union",
                format!("SELECT typeof(v) FROM (SELECT {t} AS v UNION SELECT {t})"),
            ),
            (
                "union with the base type",
                format!(
                    "SELECT typeof(v) FROM (SELECT {ZONED_INSTANT} AS v UNION ALL SELECT {t}) LIMIT 1"
                ),
            ),
            (
                "group by",
                format!("SELECT typeof(v) FROM (SELECT {t} AS v) GROUP BY v"),
            ),
            (
                "distinct",
                format!("SELECT typeof(v) FROM (SELECT DISTINCT v FROM (SELECT {t} AS v))"),
            ),
            (
                "order by",
                format!("SELECT typeof(v) FROM (SELECT {t} AS v) ORDER BY v DESC"),
            ),
            (
                "order by in a subquery",
                format!("SELECT typeof(v) FROM (SELECT {t} AS v ORDER BY v)"),
            ),
            (
                "where",
                format!("SELECT typeof(v) FROM (SELECT {t} AS v) WHERE v IS NOT NULL"),
            ),
            (
                "join",
                format!(
                    "SELECT typeof(a.v) FROM (SELECT {t} AS v) a JOIN (SELECT {t} AS v) b ON a.v = b.v"
                ),
            ),
            (
                "unnest",
                format!("SELECT typeof(u) FROM (SELECT unnest([{t}]) AS u)"),
            ),
        ] {
            assert_eq!(zoned_text(&conn, &sql), "tstz_Asia_sTokyo", "{label}");
        }
        // The values, not only the type, come through: max and ordering go by instant.
        assert_eq!(
            zoned_text(
                &conn,
                &format!("SELECT CAST(max(v) AS VARCHAR) FROM {source}")
            ),
            "2026-12-02 09:22:50.946+00"
        );
        assert_eq!(
            zoned_text(
                &conn,
                &format!("SELECT CAST(v AS VARCHAR) FROM {source} ORDER BY v DESC LIMIT 1")
            ),
            "2026-12-02 09:22:50.946+00"
        );
        conn.execute_batch(&format!("CREATE VIEW zoned_view AS SELECT {t} AS v"))
            .unwrap();
        assert_eq!(
            zoned_text(&conn, "SELECT typeof(v) FROM zoned_view"),
            "tstz_Asia_sTokyo"
        );
    }

    #[test]
    fn test_zoned_timestamp_compares_by_instant() {
        let conn = zoned_conn();
        let t = ZONED_TOKYO;
        let k = ZONED_KATHMANDU;
        let p = ZONED_INSTANT;
        let later = "CAST(TIMESTAMPTZ '2026-12-02 08:22:51+00' AS tstz__p05_c45)";
        for (expression, expected) in [
            // Against the base type, in either order.
            (format!("{t} = {p}"), "true"),
            (format!("{p} = {t}"), "true"),
            (format!("{t} < {p}"), "false"),
            (
                format!("{t} < TIMESTAMPTZ '2026-12-02 17:22:50.946+09'"),
                "false",
            ),
            (
                format!("{t} = TIMESTAMPTZ '2026-12-02 17:22:50.946+09'"),
                "true",
            ),
            // Against another zone's alias: the same instant is equal whatever the two zones are.
            (format!("{t} = {k}"), "true"),
            (format!("{k} = {t}"), "true"),
            (format!("{t} <> {k}"), "false"),
            (format!("{t} < {later}"), "true"),
            (format!("{later} > {t}"), "true"),
            (format!("{t} IS NOT DISTINCT FROM {k}"), "true"),
            // Against a plain TIMESTAMP, a DATE and a string.
            (format!("{t} > TIMESTAMP '2026-12-02 08:00:00'"), "true"),
            (format!("{t} < TIMESTAMP '2026-12-02 08:00:00'"), "false"),
            (format!("{t} = TIMESTAMP '2026-12-02 08:22:50.946'"), "true"),
            (format!("{t} > DATE '2026-12-02'"), "true"),
            (format!("{t} = '2026-12-02 08:22:50.946+00'"), "true"),
            (format!("{t} BETWEEN {p} AND {later}"), "true"),
            (format!("{t} BETWEEN {later} AND {later}"), "false"),
            (
                format!(
                    "{t} BETWEEN TIMESTAMP '2026-12-02 08:00:00' AND TIMESTAMP '2026-12-02 09:00:00'"
                ),
                "true",
            ),
            (format!("{t} IN ({p}, {later})"), "true"),
            (format!("{t} IN ({k})"), "true"),
            (format!("{t} IN ({later})"), "false"),
            (
                format!("{t} NOT IN ({later}, TIMESTAMPTZ '2026-01-01 00:00:00+00')"),
                "true",
            ),
            (format!("{t} - {k}"), "00:00:00"),
            (format!("{later} - {t}"), "00:00:00.054"),
            (format!("date_diff('millisecond', {t}, {later})"), "54"),
            (format!("epoch_ms({t})"), "1796199770946"),
            (format!("greatest({t}, {later}) = {later}"), "true"),
            (format!("COALESCE(NULL, {t}, {k}) = {p}"), "true"),
            (
                format!("CASE WHEN true THEN {t} ELSE {k} END = {p}"),
                "true",
            ),
            // One alias casts to another and keeps the instant.
            (format!("CAST({t} AS tstz__p05_c45) = {p}"), "true"),
            (
                format!("typeof(CAST({t} AS tstz__p05_c45))"),
                "tstz__p05_c45",
            ),
        ] {
            assert_eq!(
                zoned_text(&conn, &format!("SELECT CAST({expression} AS VARCHAR)")),
                expected,
                "{expression}"
            );
        }
        for (label, sql, expected) in [
            (
                "join with the base type",
                format!(
                    "SELECT count(*)::VARCHAR FROM (SELECT {t} AS v) a JOIN (SELECT {p} AS w) b ON a.v = b.w"
                ),
                "1",
            ),
            (
                "join across zones",
                format!(
                    "SELECT count(*)::VARCHAR FROM (SELECT {t} AS v) a JOIN (SELECT {k} AS v) b USING (v)"
                ),
                "1",
            ),
            (
                "join with a plain timestamp",
                format!(
                    "SELECT count(*)::VARCHAR FROM (SELECT {t} AS v) a \
                     JOIN (SELECT TIMESTAMP '2026-12-02 08:22:50.946' AS w) b ON a.v = b.w"
                ),
                "1",
            ),
            (
                "join that matches nothing",
                format!(
                    "SELECT count(*)::VARCHAR FROM (SELECT {t} AS v) a JOIN (SELECT {later} AS v) b USING (v)"
                ),
                "0",
            ),
            (
                "distinct across zones",
                format!(
                    "SELECT count(*)::VARCHAR FROM (SELECT DISTINCT v FROM (SELECT {t} AS v UNION ALL SELECT {k}))"
                ),
                "1",
            ),
            (
                "distinct keeps different instants",
                format!(
                    "SELECT count(DISTINCT v)::VARCHAR FROM (SELECT {t} AS v UNION ALL SELECT {later} UNION ALL SELECT {p})"
                ),
                "2",
            ),
            (
                "union across zones",
                format!("SELECT count(*)::VARCHAR FROM (SELECT {t} AS v UNION SELECT {k})"),
                "1",
            ),
            (
                "group by across zones",
                format!(
                    "SELECT string_agg(n::VARCHAR, ',' ORDER BY n) FROM (SELECT count(*) AS n FROM \
                     (SELECT {t} AS v UNION ALL SELECT {k} UNION ALL SELECT {later}) GROUP BY v)"
                ),
                "1,2",
            ),
            // Mixed zones settle on one type: the first for a set operation, the last for CASE.
            (
                "union of two zones takes the first",
                format!("SELECT typeof(v) FROM (SELECT {t} AS v UNION ALL SELECT {k}) LIMIT 1"),
                "tstz_Asia_sTokyo",
            ),
            (
                "case of two zones takes the last",
                format!("SELECT typeof(CASE WHEN true THEN {t} ELSE {k} END)"),
                "tstz__p05_c45",
            ),
        ] {
            assert_eq!(zoned_text(&conn, &sql), expected, "{label}");
        }
    }

    #[test]
    fn test_zoned_timestamp_casts_keep_values_and_nulls() {
        let conn = zoned_conn();
        // More rows than one vector holds, a third of them NULL, cast to the alias and back.
        let sql = "SELECT count(v)::VARCHAR || '/' || count(*)::VARCHAR || '/' || \
                   count(*) FILTER (WHERE CAST(v AS TIMESTAMPTZ) IS NOT DISTINCT FROM b)::VARCHAR \
                   FROM (SELECT b, CAST(b AS tstz_Asia_sTokyo) AS v FROM (SELECT CASE WHEN i % 3 = 0 \
                   THEN NULL ELSE TIMESTAMPTZ '2026-01-01 00:00:00+00' + to_seconds(i) END AS b \
                   FROM range(5000) r(i)))";
        assert_eq!(zoned_text(&conn, sql), "3333/5000/5000");
        // One list longer than a vector: its elements reach the cast in a single call.
        let sql = "SELECT count(v)::VARCHAR || '/' || count(*)::VARCHAR || '/' || \
                   count(*) FILTER (WHERE v IS NOT DISTINCT FROM b)::VARCHAR \
                   FROM (SELECT unnest(bs) AS b, \
                   unnest(CAST(CAST(bs AS tstz_Asia_sTokyo[]) AS TIMESTAMPTZ[])) AS v \
                   FROM (SELECT list(CASE WHEN i % 3 = 0 THEN NULL ELSE \
                   TIMESTAMPTZ '2026-01-01 00:00:00+00' + to_seconds(i) END ORDER BY i) AS bs \
                   FROM range(5000) r(i)))";
        assert_eq!(zoned_text(&conn, sql), "3333/5000/5000");
        assert_eq!(
            zoned_text(
                &conn,
                "SELECT COALESCE(CAST(CAST(NULL AS tstz_Asia_sTokyo) AS VARCHAR), 'null')"
            ),
            "null"
        );
        // The value reads as the base type does: the zone is in the type, not in the text.
        for (expression, expected) in [
            (
                format!("CAST({ZONED_TOKYO} AS VARCHAR)"),
                "2026-12-02 08:22:50.946+00",
            ),
            (
                format!("CAST(CAST({ZONED_TOKYO} AS TIMESTAMP) AS VARCHAR)"),
                "2026-12-02 08:22:50.946",
            ),
            (format!("hour({ZONED_TOKYO})::VARCHAR"), "8"),
            (
                format!("floci_to_json_string({ZONED_TOKYO})"),
                "\"2026-12-02T08:22:50.946Z\"",
            ),
            (
                "CAST(CAST('2026-12-02 08:22:50+09' AS tstz_Asia_sTokyo) AS VARCHAR)".to_string(),
                "2026-12-01 23:22:50+00",
            ),
        ] {
            assert_eq!(
                zoned_text(&conn, &format!("SELECT {expression}")),
                expected,
                "{expression}"
            );
        }
    }

    #[test]
    fn test_zoned_timestamp_cast_sets_an_output_mask_that_exists_valid() {
        use duckdb::ffi;

        const COUNT: usize = 100;
        // SAFETY: both chunks are created here with one TIMESTAMP WITH TIME ZONE column and room
        // for a standard vector, more than COUNT rows, and are destroyed once below; the cast is
        // called as DuckDB calls it, with flat vectors, and does not read its info argument.
        unsafe {
            let mut logical_type =
                ffi::duckdb_create_logical_type(ffi::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_TZ);
            let mut types = [logical_type];
            let mut input_chunk = ffi::duckdb_create_data_chunk(types.as_mut_ptr(), 1);
            let mut output_chunk = ffi::duckdb_create_data_chunk(types.as_mut_ptr(), 1);
            ffi::duckdb_destroy_logical_type(&mut logical_type);
            let input = ffi::duckdb_data_chunk_get_vector(input_chunk, 0);
            let output = ffi::duckdb_data_chunk_get_vector(output_chunk, 0);

            let values: Vec<i64> = (0..COUNT as i64).collect();
            std::ptr::copy_nonoverlapping(
                values.as_ptr(),
                ffi::duckdb_vector_get_data(input).cast::<i64>(),
                COUNT,
            );
            assert!(ffi::duckdb_vector_get_validity(input).is_null());
            // The output held NULLs before, as a vector that is used again may.
            ffi::duckdb_vector_ensure_validity_writable(output);
            let mask = ffi::duckdb_vector_get_validity(output);
            for row in [0, 63, 64, 99] {
                ffi::duckdb_validity_set_row_invalid(mask, row);
            }

            assert!(zoned_timestamp_copy_cast(
                std::ptr::null_mut(),
                COUNT as ffi::idx_t,
                input,
                output,
            ));
            let mask = ffi::duckdb_vector_get_validity(output);
            for row in 0..COUNT as ffi::idx_t {
                assert!(ffi::duckdb_validity_row_is_valid(mask, row), "row {row}");
            }
            let copied = std::slice::from_raw_parts(
                ffi::duckdb_vector_get_data(output).cast::<i64>(),
                COUNT,
            );
            assert_eq!(copied, values);

            ffi::duckdb_destroy_data_chunk(&mut input_chunk);
            ffi::duckdb_destroy_data_chunk(&mut output_chunk);
        }
    }

    #[test]
    fn test_zoned_timestamp_columns_and_values_in_query_results() {
        let conn = zoned_conn();
        let sql = format!(
            "WITH c AS (SELECT {ZONED_TOKYO} AS ts) \
             SELECT max(ts) AS ts, [ts] AS list, {ZONED_INSTANT} AS base FROM c GROUP BY ts"
        );
        let session = conn.session().unwrap();
        let (columns, rows) = run_statement(&session, &sql, &types(&["SELECT"]), true).unwrap();
        let types: Vec<(&str, &str)> = columns
            .iter()
            .map(|c| (c.name.as_str(), c.type_name.as_str()))
            .collect();
        assert_eq!(
            types,
            vec![
                ("ts", "tstz_Asia_sTokyo"),
                ("list", "tstz_Asia_sTokyo[]"),
                ("base", "TIMESTAMP WITH TIME ZONE"),
            ]
        );
        // The value keeps the encoding of the base type: the instant in UTC.
        assert_eq!(rows[0]["ts"], serde_json::json!("2026-12-02T08:22:50.946Z"));
        assert_eq!(
            rows[0]["list"],
            serde_json::json!(["2026-12-02T08:22:50.946Z"])
        );
        assert_eq!(rows[0]["base"], rows[0]["ts"]);
    }

    #[test]
    fn test_zoned_timestamp_functions_work_on_a_fresh_connection() {
        // Nothing here loads ICU before the alias is used, as in a request.
        let conn = open_conn().unwrap();
        conn.register_zoned_timestamps(&[ZONED_TOKYO]).unwrap();
        assert_eq!(
            zoned_text(
                &conn,
                &format!("SELECT typeof({ZONED_TOKYO} + INTERVAL 1 HOUR)")
            ),
            "TIMESTAMP WITH TIME ZONE"
        );
        assert_eq!(
            zoned_text(
                &conn,
                &format!("SELECT epoch_ms({ZONED_TOKYO} + INTERVAL 1 HOUR)::VARCHAR")
            ),
            "1796203370946"
        );
    }

    /// The shapes below work for the base type and not for an alias. They are pinned so a DuckDB
    /// upgrade that changes one shows up, and so the way around each stays checked.
    #[test]
    fn test_zoned_timestamp_shapes_that_need_the_base_type() {
        let conn = zoned_conn();
        conn.execute_batch(
            "CREATE TABLE zt AS SELECT CAST(b AS tstz_Asia_sTokyo) AS z, b, i FROM (SELECT \
             TIMESTAMPTZ '2026-12-02 00:00:00+00' + to_minutes(i::INTEGER) AS b, i FROM range(300) r(i));
             CREATE TABLE zk AS SELECT CAST(b AS tstz__p05_c45) AS z FROM zt WHERE i % 2 = 0;",
        )
        .unwrap();
        let unimplemented = "Unimplemented type for cast";
        for (failing, working, expected) in [
            // DuckDB plans these casts without the registered ones.
            (
                "SELECT count(*)::VARCHAR FROM zt WHERE z IN (SELECT b FROM zt WHERE i < 10)",
                "SELECT count(*)::VARCHAR FROM zt WHERE CAST(z AS TIMESTAMPTZ) IN (SELECT b FROM zt WHERE i < 10)",
                "10",
            ),
            (
                "SELECT count(*)::VARCHAR FROM zt WHERE z = ANY (SELECT z FROM zk)",
                "SELECT count(*)::VARCHAR FROM zt WHERE CAST(z AS TIMESTAMPTZ) = ANY (SELECT CAST(z AS TIMESTAMPTZ) FROM zk)",
                "150",
            ),
            (
                "SELECT max(c)::VARCHAR FROM (SELECT count(*) OVER (ORDER BY z RANGE BETWEEN \
                 INTERVAL 1 HOUR PRECEDING AND CURRENT ROW) AS c FROM zt)",
                "SELECT max(c)::VARCHAR FROM (SELECT count(*) OVER (ORDER BY CAST(z AS TIMESTAMPTZ) RANGE BETWEEN \
                 INTERVAL 1 HOUR PRECEDING AND CURRENT ROW) AS c FROM zt)",
                "61",
            ),
            // The casts ICU registers for the base type are not found for an alias.
            (
                "SELECT CAST(z AS DATE)::VARCHAR FROM zt WHERE i = 0",
                "SELECT CAST(CAST(z AS TIMESTAMPTZ) AS DATE)::VARCHAR FROM zt WHERE i = 0",
                "2026-12-02",
            ),
        ] {
            assert!(
                zoned_error(&conn, failing).contains(unimplemented),
                "{failing}"
            );
            assert_eq!(zoned_text(&conn, working), expected, "{working}");
        }
        // DuckDB 2.0 casts a lag's default to the alias itself, so either form of it works.
        for lag in [
            "SELECT count(l)::VARCHAR FROM (SELECT lag(z, 1, TIMESTAMPTZ '2000-01-01 00:00:00+00') \
             OVER (ORDER BY i) AS l FROM zt)",
            "SELECT count(l)::VARCHAR FROM (SELECT lag(z, 1, CAST(TIMESTAMPTZ '2000-01-01 00:00:00+00' \
             AS tstz_Asia_sTokyo)) OVER (ORDER BY i) AS l FROM zt)",
        ] {
            assert_eq!(zoned_text(&conn, lag), "300", "{lag}");
        }
        // A string that names its zone is read by ICU's cast, which an alias does not get.
        assert!(
            zoned_error(
                &conn,
                "SELECT CAST(CAST('2026-12-02 09:00:00 Asia/Tokyo' AS tstz_Asia_sTokyo) AS VARCHAR)"
            )
            .contains("not UTC")
        );
        assert_eq!(
            zoned_text(
                &conn,
                "SELECT CAST(CAST(CAST('2026-12-02 09:00:00 Asia/Tokyo' AS TIMESTAMPTZ) AS tstz_Asia_sTokyo) AS VARCHAR)"
            ),
            "2026-12-02 00:00:00+00"
        );
        // TRY_CAST hides the missing cast as a NULL.
        assert_eq!(
            zoned_text(
                &conn,
                "SELECT COALESCE(TRY_CAST(z AS DATE)::VARCHAR, 'null') FROM zt WHERE i = 0"
            ),
            "null"
        );
        // The same shapes over one alias, or with the alias on the right, need no cast.
        for (sql, expected) in [
            (
                "SELECT count(*)::VARCHAR FROM zt WHERE z IN (SELECT z FROM zt WHERE i < 10)",
                "10",
            ),
            (
                "SELECT count(*)::VARCHAR FROM zt WHERE b IN (SELECT z FROM zt WHERE i < 10)",
                "10",
            ),
            (
                "SELECT count(*)::VARCHAR FROM zt WHERE z IN (TIMESTAMPTZ '2026-12-02 00:00:00+00', b)",
                "300",
            ),
            (
                "SELECT count(*)::VARCHAR FROM zt WHERE EXISTS (SELECT 1 FROM zk WHERE zk.z = zt.z)",
                "150",
            ),
            ("SELECT count(*)::VARCHAR FROM zt JOIN zk USING (z)", "150"),
            (
                "SELECT count(*)::VARCHAR FROM zt a ASOF JOIN zk c ON a.z >= c.z",
                "300",
            ),
        ] {
            assert_eq!(zoned_text(&conn, sql), expected, "{sql}");
        }
        // The base type takes the alias of the other side, whichever comes first.
        assert_eq!(
            zoned_text(
                &conn,
                "SELECT typeof(v) FROM (SELECT b AS v FROM zt UNION ALL SELECT z FROM zk) LIMIT 1"
            ),
            "tstz__p05_c45"
        );
        assert_eq!(
            zoned_text(&conn, "SELECT typeof(COALESCE(b, z)) FROM zt LIMIT 1"),
            "tstz_Asia_sTokyo"
        );
    }

    /// Conversions between an alias and other types do not read the session time zone, unlike
    /// the ones ICU provides for the base type: they take the UTC reading.
    #[test]
    fn test_zoned_timestamp_conversions_ignore_the_session_time_zone() {
        let conn = zoned_conn();
        conn.execute_batch("SET TimeZone = 'Asia/Tokyo';").unwrap();
        let z = ZONED_TOKYO;
        let b = ZONED_INSTANT;
        for (expression, expected) in [
            (
                format!("CAST({z} AS VARCHAR)"),
                "2026-12-02 08:22:50.946+00",
            ),
            (
                format!("CAST({b} AS VARCHAR)"),
                "2026-12-02 17:22:50.946+09",
            ),
            (
                format!("CAST(CAST({z} AS TIMESTAMP) AS VARCHAR)"),
                "2026-12-02 08:22:50.946",
            ),
            (
                format!("CAST(CAST({b} AS TIMESTAMP) AS VARCHAR)"),
                "2026-12-02 17:22:50.946",
            ),
            (
                format!("CAST({z} = TIMESTAMP '2026-12-02 08:22:50.946' AS VARCHAR)"),
                "true",
            ),
            (
                format!("CAST({b} = TIMESTAMP '2026-12-02 17:22:50.946' AS VARCHAR)"),
                "true",
            ),
            (
                "CAST(epoch_ms(CAST('2026-12-02 08:22:50.946' AS tstz_Asia_sTokyo)) AS VARCHAR)"
                    .to_string(),
                "1796199770946",
            ),
            (
                "CAST(epoch_ms(CAST('2026-12-02 17:22:50.946' AS TIMESTAMPTZ)) AS VARCHAR)"
                    .to_string(),
                "1796199770946",
            ),
            // Through the base type the session time zone applies again.
            (
                format!("CAST(CAST({z} AS TIMESTAMPTZ) AS VARCHAR)"),
                "2026-12-02 17:22:50.946+09",
            ),
            (format!("CAST(hour({z}) AS VARCHAR)"), "17"),
            // Against the base type and another alias nothing is converted.
            (format!("CAST({z} = {b} AS VARCHAR)"), "true"),
            (format!("CAST({z} = {ZONED_KATHMANDU} AS VARCHAR)"), "true"),
        ] {
            assert_eq!(
                zoned_text(&conn, &format!("SELECT {expression}")),
                expected,
                "{expression}"
            );
        }
    }

    #[test]
    fn test_zoned_timestamp_pair_casts_stop_past_the_limit() {
        let names = |count: usize| -> String {
            (0..count)
                .map(|i| zoned_timestamp_alias(&format!("Zone/{i}")))
                .collect::<Vec<_>>()
                .join(" ")
        };
        let across =
            "SELECT CAST(CAST(now() AS tstz_Zone_s0) = CAST(now() AS tstz_Zone_s1) AS VARCHAR)";
        let with_base = "SELECT CAST(CAST(now() AS tstz_Zone_s0) = now() AS VARCHAR)";

        let conn = open_conn().unwrap();
        conn.register_zoned_timestamps(&[&names(ZONED_TIMESTAMP_MAX_PAIRED)])
            .unwrap();
        assert_eq!(zoned_text(&conn, across), "true");

        let conn = open_conn().unwrap();
        conn.register_zoned_timestamps(&[&names(ZONED_TIMESTAMP_MAX_PAIRED + 1)])
            .unwrap();
        assert!(zoned_error(&conn, across).contains("Unimplemented type for cast"));
        assert_eq!(zoned_text(&conn, with_base), "true");
        // Many names stay cheap: the registrations grow with the names, not their square.
        let conn = open_conn().unwrap();
        let start = std::time::Instant::now();
        conn.register_zoned_timestamps(&[&names(ZONED_TIMESTAMP_MAX_TYPES)])
            .unwrap();
        assert!(start.elapsed() < std::time::Duration::from_secs(10));
        assert_eq!(zoned_text(&conn, with_base), "true");
        // One more than that is refused before anything is registered.
        let conn = open_conn().unwrap();
        let error = conn
            .register_zoned_timestamps(&[&names(ZONED_TIMESTAMP_MAX_TYPES + 1)])
            .unwrap_err()
            .to_string();
        assert!(error.contains("1001 zoned timestamp types"), "{error}");
        let count = "SELECT count(*)::VARCHAR FROM duckdb_types() WHERE type_name ILIKE 'tstz\\_%' ESCAPE '\\'";
        assert_eq!(zoned_text(&conn, count), "0");
    }

    #[test]
    fn test_zoned_timestamp_types_exist_only_when_the_sql_names_them() {
        let conn = open_conn().unwrap();
        let count = "SELECT count(*)::VARCHAR FROM duckdb_types() WHERE type_name ILIKE 'tstz\\_%' ESCAPE '\\'";
        assert_eq!(zoned_text(&conn, count), "0");
        assert!(
            conn.prepare(&format!("SELECT {ZONED_TOKYO}"))
                .unwrap_err()
                .to_string()
                .contains("tstz_Asia_sTokyo")
        );
        conn.register_zoned_timestamps(&["SELECT 1", "SELECT CAST(x AS tstz_Europe_sParis)"])
            .unwrap();
        assert_eq!(zoned_text(&conn, count), "1");
        assert_eq!(
            zoned_text(&conn, "SELECT typeof(CAST(now() AS tstz_Europe_sParis))"),
            "tstz_Europe_sParis"
        );
    }
}

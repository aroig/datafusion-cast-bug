//! Minimal reproducer for DataFusion struct field reordering bug
//! 
//! BUG: DataFusion's cast operation maps struct fields by position instead of by name
//! 
//! To reproduce:
//! 
//!     cargo run
//! 
//! Expected behavior: When casting struct {b: 3, a: 4} to schema [a, b], 
//! result should be {a: 4, b: 3} (mapped by field name)
//! 
//! Actual behavior: Result is {a: 3, b: 4} (mapped by position)

use std::sync::Arc;
use arrow::array::{AsArray, Int64Array, RecordBatch, StructArray};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use arrow::array::types::Int64Type;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{cast, col};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== DataFusion Struct Field Reordering Bug Reproducer ===\n");

    // Create source struct with field order [b, a] and values [3, 4]
    let source_fields = Fields::from(vec![
        Field::new("b", DataType::Int64, false),
        Field::new("a", DataType::Int64, false),
    ]);
    
    let source_struct = StructArray::new(
        source_fields.clone(),
        vec![
            Arc::new(Int64Array::from(vec![3i64])), // b = 3
            Arc::new(Int64Array::from(vec![4i64])), // a = 4  
        ],
        None,
    );

    let source_schema = Arc::new(Schema::new(vec![
        Field::new("x", DataType::Struct(source_fields), false),
    ]));
    
    let source_batch = RecordBatch::try_new(
        source_schema.clone(),
        vec![Arc::new(source_struct)],
    )?;

    // Show original data
    let src_struct = source_batch.column(0).as_struct();
    let src_a = src_struct.column_by_name("a").unwrap().as_primitive::<Int64Type>().value(0);
    let src_b = src_struct.column_by_name("b").unwrap().as_primitive::<Int64Type>().value(0);
    println!("Source data:");
    println!("  Field order: [b, a]");
    println!("  Values: b={}, a={}", src_b, src_a);
    println!("  Raw struct: {{\"b\": {}, \"a\": {}}}", src_b, src_a);

    // Target schema with reordered fields [a, b]
    let target_fields = Fields::from(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]);
    
    let target_schema = Arc::new(Schema::new(vec![
        Field::new("x", DataType::Struct(target_fields), false),
    ]));

    println!("\nTarget schema:");
    println!("  Field order: [a, b] (reordered!)");

    // Test DataFusion cast expression
    let ctx = SessionContext::new();
    
    let provider = datafusion::datasource::memory::MemTable::try_new(
        source_schema.clone(),
        vec![vec![source_batch]],
    )?;
    
    ctx.register_table("source", Arc::new(provider))?;
    
    let cast_expr = cast(
        col("x"),
        target_schema.field(0).data_type().clone(),
    );

    println!("\nExecuting DataFusion CAST operation...");

    let df = ctx
        .table("source").await?
        .select(vec![cast_expr.alias("x_casted")])?;
    
    let result_batches = df.collect().await?;
    let result_batch = &result_batches[0];
    
    let result_struct = result_batch.column(0).as_struct();
    let result_a = result_struct.column_by_name("a").unwrap().as_primitive::<Int64Type>().value(0);
    let result_b = result_struct.column_by_name("b").unwrap().as_primitive::<Int64Type>().value(0);
    
    println!("\nDataFusion cast result:");
    println!("  Values: a={}, b={}", result_a, result_b);
    println!("  Raw struct: {{\"a\": {}, \"b\": {}}}", result_a, result_b);
    
    println!("\n=== Analysis ===");
    if result_a == 4 && result_b == 3 {
        println!("✅ CORRECT: Values mapped by field name");
        println!("   Source a=4 → Target a=4 ✓");
        println!("   Source b=3 → Target b=3 ✓");
    } else {
        println!("❌ BUG: Values mapped by position instead of field name!");
        println!("   Expected (field name mapping):");
        println!("     Source a=4 → Target a=4");
        println!("     Source b=3 → Target b=3");
        println!("   Actual (position mapping):");
        println!("     Source position[0]=3 → Target a=3 (WRONG)");  
        println!("     Source position[1]=4 → Target b=4 (WRONG)");
        println!("   DataFusion incorrectly maps struct fields by position, not by name!");
    }
    
    Ok(())
}
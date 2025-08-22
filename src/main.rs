use std::sync::Arc;
use arrow::array::{Int64Array, RecordBatch, StructArray};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{cast, col};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ctx = SessionContext::new();
    
    // Source: struct with fields [b=3, a=4]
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
    
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("s", DataType::Struct(source_fields), false)])),
        vec![Arc::new(source_struct)],
    )?;
    
    let table = datafusion::datasource::memory::MemTable::try_new(
        batch.schema(),
        vec![vec![batch]],
    )?;
    
    ctx.register_table("t", Arc::new(table))?;
    
    // Target: reorder fields to [a, b]
    let target_type = DataType::Struct(Fields::from(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]));
    
    // Execute cast
    let result = ctx
        .table("t").await?
        .select(vec![cast(col("s"), target_type)])?
        .collect().await?;
    
    println!("Bug: Cast maps by position, not name. Expected a=4,b=3 but got:");
    println!("{:?}", result[0]);
    
    Ok(())
}
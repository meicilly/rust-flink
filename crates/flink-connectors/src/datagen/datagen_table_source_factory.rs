use super::{DatagenOptions, DatagenSource};
use crate::common::*;
use flink_table_common::*;
use rh_common_error::Result;
#[derive(Default)]
pub struct DatagenTableSourceFactory;
factory!(
    DatagenTableSourceFactory,
    "datagen",
    [],
    [
        "number-of-rows",
        "rows-per-second",
        "seed",
        "scan.parallelism"
    ]
);
impl DynamicTableSourceFactory for DatagenTableSourceFactory {
    fn create_dynamic_table_source(
        &self,
        c: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>> {
        FactoryUtil::validate_factory_options(self, c.options())?;
        Ok(Box::new(DatagenSource::new(
            c.schema().clone(),
            DatagenOptions {
                number_of_rows: c
                    .options()
                    .get("number-of-rows")
                    .map(|_| number(c, "number-of-rows", 0))
                    .transpose()?,
                rows_per_second: number(c, "rows-per-second", 10000)?,
                seed: number(c, "seed", 0)?,
                splits: number(c, "scan.parallelism", 1)?,
            },
        )?))
    }
}
impl DynamicTableSource for DatagenSource {
    fn as_summary_string(&self) -> String {
        "datagen".into()
    }
    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }
    fn scan_rows(&self) -> Result<Vec<RowData>> {
        let count = self
            .options
            .number_of_rows
            .ok_or_else(|| invalid("bounded datagen scan requires number-of-rows"))?;
        Ok((0..count).map(|i| self.row_at(i)).collect())
    }
}

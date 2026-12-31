//! Native, read-only Zarr access for PostgreSQL.

use pgrx::prelude::*;

pg_module_magic!();

mod zarr;

extension_sql!(
    r#"
    CREATE FOREIGN DATA WRAPPER zarr_fdw
        HANDLER zarr_fdw_handler
        VALIDATOR zarr_fdw_validator;
    COMMENT ON FOREIGN DATA WRAPPER zarr_fdw IS 'Read-only access to Zarr v2 and v3 arrays';
    "#,
    name = "register_zarr_fdw",
    finalize
);

#[cfg(test)]
pub mod pg_test {
    pub fn setup(_options: Vec<&str>) {}

    pub fn postgresql_conf_options() -> Vec<&'static str> {
        vec![]
    }
}

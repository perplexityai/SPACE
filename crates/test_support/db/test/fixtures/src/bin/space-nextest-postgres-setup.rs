use std::env;
use std::error::Error;
use std::path::PathBuf;

use pplx_space_db_test_fixtures::{
    check_postgres_migrations_current, initialize_postgres_template,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    const USAGE: &str = "usage: space-nextest-postgres-setup \
        [--check-migrations <directory>] <postgres-admin-database-url>";
    let mut args = env::args().skip(1);
    let mut admin_database_url = args.next().ok_or(USAGE)?;
    // A binary built before this option existed takes it for the URL and
    // fails, so it cannot pass unchecked either.
    if admin_database_url == "--check-migrations" {
        let directory = PathBuf::from(args.next().ok_or(USAGE)?);
        check_postgres_migrations_current(&directory).await?;
        admin_database_url = args.next().ok_or(USAGE)?;
    }
    initialize_postgres_template(&admin_database_url).await
}

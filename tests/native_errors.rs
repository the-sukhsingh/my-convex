//! Native errors must unwind their locks and release the database on close.
//! These are internal fixed-SQL fixtures, not a public SQL execution API.
use duckdb::Connection;

#[test]
fn native_execution_failure_does_not_poison_connection_or_hold_the_file_open() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("native-errors.duckdb");
    {
        let connection = Connection::open(&path).unwrap();
        for _ in 0..2 {
            let result = connection.query_row("SELECT CAST(? AS BIGINT)", ["invalid"], |row| {
                row.get::<_, i64>(0)
            });
            let error = result.unwrap_err().to_string();
            assert!(
                error.contains("Conversion"),
                "expected a recoverable native error: {error}"
            );
            let value: i64 = connection
                .query_row("SELECT 42", [], |row| row.get(0))
                .unwrap();
            assert_eq!(value, 42);
        }
        connection
            .execute_batch(
                "CREATE TABLE fixture (value BIGINT PRIMARY KEY); INSERT INTO fixture VALUES (1);",
            )
            .unwrap();
        for _ in 0..2 {
            assert!(
                connection
                    .execute("INSERT INTO fixture VALUES (1)", [])
                    .is_err()
            );
            let count: i64 = connection
                .query_row("SELECT count(*) FROM fixture", [], |row| row.get(0))
                .unwrap();
            assert_eq!(count, 1);
        }
    }
    // Reopen through the production engine as well, including its catalog
    // migration and native system-library linkage.
    let db = analytics_db::Engine::open(path).unwrap();
    assert_eq!(db.snapshot().unwrap().commit_id(), "0");
}
